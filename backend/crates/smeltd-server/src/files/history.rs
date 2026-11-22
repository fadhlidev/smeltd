//! Revision history of project files, kept in the project folder under
//! `.smeltd/history/<path>.revs/<id>`.
//!
//! Every content a file had when the API saved, deleted or restored it is
//! one revision (content edited outside the API is caught the next time the
//! API changes the file). Ids are UUID v7, so they sort by time and carry
//! their timestamp. A revision equal to the newest one isn't stored again.
//! Only the newest [`KEEP`] revisions per file are kept. The folder starts
//! with `.`, so the file API never lists or serves it as a project file.

use cap_std::fs::Dir;
use serde::Serialize;
use uuid::Uuid;

use super::error::FileError;
use super::path::RelPath;
use super::store::{Store, etag_text};

/// Folder holding all revisions, relative to the project root.
pub const DIR: &str = ".smeltd/history";

/// Revisions kept per file; older ones are deleted.
pub const KEEP: usize = 100;

/// One stored revision.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, utoipa::ToSchema)]
pub struct Revision {
    /// Revision id (UUID v7).
    pub id: String,
    /// When it was recorded, RFC 3339 UTC with milliseconds.
    pub created_at: String,
    /// Size in bytes.
    pub size: u64,
    /// ETag of the content (same as the file's ETag had then).
    pub etag: String,
}

/// Folder of `path`'s revisions, relative to the project root.
fn revs_dir(path: &RelPath) -> String {
    format!("{DIR}/{}.revs", path.as_str())
}

/// Checks a revision id from a request: only UUIDs, so it can't name
/// another file.
fn parse_id(id: &str) -> Result<Uuid, FileError> {
    Uuid::parse_str(id).map_err(|_| FileError::NotFound(format!("There is no revision \"{id}\".")))
}

/// Revision ids of `path`, oldest first; empty when there are none.
fn ids(root: &Dir, path: &RelPath) -> Result<Vec<Uuid>, FileError> {
    let dir = revs_dir(path);
    let entries = match root.read_dir(&dir) {
        Ok(e) => e,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(FileError::io(&dir, e)),
    };
    let mut ids = Vec::new();
    for entry in entries {
        let entry = entry.map_err(|e| FileError::io(&dir, e))?;
        let is_file = entry.file_type().is_ok_and(|t| t.is_file());
        if let Some(id) = entry
            .file_name()
            .to_str()
            .and_then(|n| Uuid::parse_str(n).ok())
            && is_file
        {
            ids.push(id);
        }
    }
    ids.sort();
    Ok(ids)
}

/// Records `bytes` as the newest revision of `path`, unless the newest one
/// already holds it, then drops revisions beyond [`KEEP`].
///
/// # Errors
/// The history folder can't be written.
pub fn keep(store: &Store, path: &RelPath, bytes: &[u8]) -> Result<(), FileError> {
    let root = store.root();
    let dir = revs_dir(path);
    let existing = ids(root, path)?;
    if let Some(last) = existing.last()
        && root.read(format!("{dir}/{last}")).is_ok_and(|b| b == bytes)
    {
        return Ok(());
    }
    root.create_dir_all(&dir)
        .map_err(|e| FileError::io(&dir, e))?;
    let id = Uuid::now_v7();
    let file = format!("{dir}/{id}");
    root.write(&file, bytes)
        .map_err(|e| FileError::io(&file, e))?;
    let excess = (existing.len() + 1).saturating_sub(KEEP);
    for old in &existing[..excess] {
        let _ = root.remove_file(format!("{dir}/{old}"));
    }
    Ok(())
}

/// Revisions of `path`, newest first. Works for deleted files too.
///
/// # Errors
/// The history folder can't be read.
pub fn list(store: &Store, path: &RelPath) -> Result<Vec<Revision>, FileError> {
    let root = store.root();
    let dir = revs_dir(path);
    let mut out = Vec::new();
    for id in ids(root, path)?.into_iter().rev() {
        let file = format!("{dir}/{id}");
        let bytes = root.read(&file).map_err(|e| FileError::io(&file, e))?;
        out.push(Revision {
            id: id.to_string(),
            created_at: created_at(&id),
            size: bytes.len() as u64,
            etag: etag_text(&bytes),
        });
    }
    Ok(out)
}

/// Content of revision `id` of `path`.
///
/// # Errors
/// 404 for an unknown id.
pub fn read(store: &Store, path: &RelPath, id: &str) -> Result<Vec<u8>, FileError> {
    let id = parse_id(id)?;
    let file = format!("{}/{id}", revs_dir(path));
    store.root().read(&file).map_err(|e| match e.kind() {
        std::io::ErrorKind::NotFound => {
            FileError::NotFound(format!("\"{}\" has no revision \"{id}\".", path.as_str()))
        }
        _ => FileError::io(&file, e),
    })
}

/// Moves the revisions of `from` (a file or a whole folder) to `to`,
/// merging with revisions `to` may still have from an earlier file.
///
/// # Errors
/// The history folder can't be changed.
pub fn rename(store: &Store, from: &RelPath, to: &RelPath) -> Result<(), FileError> {
    let root = store.root();
    for (f, t) in [
        (revs_dir(from), revs_dir(to)),
        (
            format!("{DIR}/{}", from.as_str()),
            format!("{DIR}/{}", to.as_str()),
        ),
    ] {
        if root.symlink_metadata(&f).is_ok() {
            merge_move(root, &f, &t)?;
        }
    }
    Ok(())
}

/// Moves `from` to `to`; when `to` is an existing folder, moves the
/// children of `from` into it one by one and removes `from`.
fn merge_move(root: &Dir, from: &str, to: &str) -> Result<(), FileError> {
    let is_dir = |p: &str| root.symlink_metadata(p).is_ok_and(|m| m.is_dir());
    if !(is_dir(from) && is_dir(to)) {
        if let Some((parent, _)) = to.rsplit_once('/') {
            root.create_dir_all(parent)
                .map_err(|e| FileError::io(parent, e))?;
        }
        return root
            .rename(from, root, to)
            .map_err(|e| FileError::io(from, e));
    }
    for entry in root.read_dir(from).map_err(|e| FileError::io(from, e))? {
        let name = entry.map_err(|e| FileError::io(from, e))?.file_name();
        let name = name.to_string_lossy();
        merge_move(root, &format!("{from}/{name}"), &format!("{to}/{name}"))?;
    }
    root.remove_dir(from).map_err(|e| FileError::io(from, e))
}

/// Timestamp of a v7 id as RFC 3339 UTC; ids without one give the epoch.
fn created_at(id: &Uuid) -> String {
    let (secs, nanos) = id.get_timestamp().map_or((0, 0), |t| t.to_unix());
    chrono::DateTime::from_timestamp(i64::try_from(secs).unwrap_or(0), nanos)
        .unwrap_or_default()
        .to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
}

/// Unified diff from `old` to `new`, labelled `a/<path>` and `b/<path>`.
/// Binary (non UTF-8) content is compared lossily.
pub fn diff(path: &RelPath, old: &[u8], new: &[u8]) -> String {
    let (old, new) = (String::from_utf8_lossy(old), String::from_utf8_lossy(new));
    let p = path.as_str();
    similar::TextDiff::from_lines(old.as_ref(), new.as_ref())
        .unified_diff()
        .context_radius(3)
        .header(&format!("a/{p}"), &format!("b/{p}"))
        .to_string()
}
