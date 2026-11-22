//! File operations on the project folder, behind one sandboxed folder handle.
//!
//! Every path is opened through a [`cap_std::fs::Dir`] for the project root,
//! so `..`, absolute paths and symlinks can't reach outside it even when a
//! [`RelPath`] check is missed. Writes go to a temp file in the target folder
//! that is synced and then renamed over the old file: a reader sees the old
//! or the new content, never half of it, and a crash leaves the old file.
//!
//! Callers serialise mutations (see [`super::Files`]); the checks of
//! `If-Match`/`If-None-Match` and the write are one step under that lock.

use std::io::Write;
use std::path::Path;

use cap_std::fs::Dir;
use cap_tempfile::TempFile;
use headers::{ETag, IfMatch, IfNoneMatch};
use serde::Serialize;
use sha2::{Digest, Sha256};

use super::error::FileError;
use super::history;
use super::path::RelPath;

/// One file or folder in the project tree.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, utoipa::ToSchema)]
pub struct Entry {
    /// Project-relative path.
    pub path: String,
    /// `file` or `folder`.
    pub kind: &'static str,
    /// Size in bytes (files only).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub size: Option<u64>,
}

/// Conditions a client sends with a change, from its last read.
#[derive(Debug, Default, Clone)]
pub struct Precondition {
    /// Change only if the file still has this ETag (`*`: if it exists).
    pub if_match: Option<IfMatch>,
    /// `*` means create only: fail if the file exists.
    pub if_none_match: Option<IfNoneMatch>,
}

/// Result of a write.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Written {
    /// The file didn't exist before.
    pub created: bool,
    /// ETag of the new content.
    pub etag: ETag,
    /// The same ETag as text (`"<sha256 hex>"`), for JSON bodies.
    pub etag_text: String,
    /// Size of the new content in bytes.
    pub size: u64,
}

/// ETag text of `bytes` (`"<sha256 hex>"`): changes exactly when the
/// content does, also for edits made outside the API.
pub fn etag_text(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(66);
    out.push('"');
    for b in Sha256::digest(bytes) {
        out.push_str(&format!("{b:02x}"));
    }
    out.push('"');
    out
}

/// [`etag_text`] as a typed header.
pub fn etag(bytes: &[u8]) -> ETag {
    etag_text(bytes)
        .parse()
        .expect("hex in quotes is a valid ETag")
}

/// The project folder, opened once.
#[derive(Debug)]
pub struct Store {
    /// Handle every path is resolved under.
    root: Dir,
}

impl Store {
    /// Opens the project folder `dir`.
    ///
    /// # Errors
    /// The folder can't be opened.
    pub fn open(dir: &Path) -> std::io::Result<Self> {
        let root = Dir::open_ambient_dir(dir, cap_std::ambient_authority())?;
        Ok(Self { root })
    }

    /// The root handle, for the revision store.
    pub(super) fn root(&self) -> &Dir {
        &self.root
    }

    /// Every visible file and folder, sorted by path. Names starting with
    /// `.` (`.git`, `.smeltd`) and symlinks are left out.
    ///
    /// # Errors
    /// A folder can't be read.
    pub fn list(&self) -> Result<Vec<Entry>, FileError> {
        let mut out = Vec::new();
        walk(&self.root, "", &mut out)?;
        out.sort_by(|a, b| a.path.cmp(&b.path));
        Ok(out)
    }

    /// Content of the file at `path` with its ETag.
    ///
    /// # Errors
    /// Missing file (404), folder (400) or I/O failure.
    pub fn read(&self, path: &RelPath) -> Result<(Vec<u8>, ETag), FileError> {
        let bytes = self
            .read_opt(path)?
            .ok_or_else(|| FileError::NotFound(format!("\"{}\" doesn't exist.", path.as_str())))?;
        let tag = etag(&bytes);
        Ok((bytes, tag))
    }

    /// Content of `path`, or `None` when there is no file.
    pub(super) fn read_opt(&self, path: &RelPath) -> Result<Option<Vec<u8>>, FileError> {
        match self.root.read(path.as_str()) {
            Ok(b) => Ok(Some(b)),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(FileError::io(path.as_str(), e)),
        }
    }

    /// Writes `bytes` to `path` when `pre` holds, creating missing folders.
    /// Overwriting needs `If-Match` so a client can't silently drop someone
    /// else's change; creating needs nothing (`If-None-Match: *` makes it
    /// create-only). The saved content is kept as a revision.
    ///
    /// # Errors
    /// 412 when a condition fails, 428 when `If-Match` is missing for an
    /// existing file, 400 when the path is a folder, I/O failures.
    pub fn write(
        &self,
        path: &RelPath,
        bytes: &[u8],
        pre: &Precondition,
    ) -> Result<Written, FileError> {
        let current = self.read_opt(path)?;
        check(path, current.as_deref(), pre, "overwrite")?;
        if let Some(cur) = &current {
            history::keep(self, path, cur)?;
        }
        if let Some(parent) = path.parent() {
            self.root
                .create_dir_all(parent)
                .map_err(|e| FileError::io(parent, e))?;
        }
        self.replace(path, bytes)?;
        if let Err(e) = history::keep(self, path, bytes) {
            // The file is saved; the next change records this content again.
            tracing::warn!(path = path.as_str(), error = %e, "revision not recorded");
        }
        Ok(Written {
            created: current.is_none(),
            etag: etag(bytes),
            etag_text: etag_text(bytes),
            size: bytes.len() as u64,
        })
    }

    /// Writes `bytes` to a synced temp file next to `path` and renames it
    /// over `path`, keeping the old file's permissions.
    fn replace(&self, path: &RelPath, bytes: &[u8]) -> Result<(), FileError> {
        let io = |e| FileError::io(path.as_str(), e);
        let dir = match path.parent() {
            Some(p) => self.root.open_dir(p).map_err(io)?,
            None => self.root.try_clone().map_err(io)?,
        };
        let mut tmp = TempFile::new(&dir).map_err(io)?;
        tmp.write_all(bytes).map_err(io)?;
        if let Ok(meta) = dir.metadata(path.file_name()) {
            tmp.as_file()
                .set_permissions(meta.permissions())
                .map_err(io)?;
        }
        tmp.as_file().sync_all().map_err(io)?;
        tmp.replace(path.file_name()).map_err(io)
    }

    /// Deletes the file or folder at `path`. A file needs `If-Match`; a
    /// folder must be empty unless `recursive`. Revisions stay, so a deleted
    /// file can be restored; content edited outside the API is kept first.
    ///
    /// # Errors
    /// 404 missing, 409 folder not empty, 412/428 conditions, I/O failures.
    pub fn delete(
        &self,
        path: &RelPath,
        pre: &Precondition,
        recursive: bool,
    ) -> Result<(), FileError> {
        let p = path.as_str();
        let meta = self
            .root
            .symlink_metadata(p)
            .map_err(|e| FileError::io(p, e))?;
        if !meta.is_dir() {
            let current = self.read_opt(path)?;
            check(path, current.as_deref(), pre, "delete")?;
            if let Some(cur) = &current {
                history::keep(self, path, cur)?;
            }
            return self.root.remove_file(p).map_err(|e| FileError::io(p, e));
        }
        if !recursive {
            return self.root.remove_dir(p).map_err(|e| FileError::io(p, e));
        }
        let mut inside = Vec::new();
        walk(
            &self.root.open_dir(p).map_err(|e| FileError::io(p, e))?,
            p,
            &mut inside,
        )?;
        for e in inside.iter().filter(|e| e.kind == "file") {
            let file = RelPath::parse(&e.path)?;
            if let Some(cur) = self.read_opt(&file)? {
                history::keep(self, &file, &cur)?;
            }
        }
        self.root.remove_dir_all(p).map_err(|e| FileError::io(p, e))
    }

    /// Moves the file or folder `from` to `to` (missing folders are
    /// created), taking its revisions along. Never overwrites.
    ///
    /// # Errors
    /// 404 missing source, 409 when `to` exists, 400 moving a folder into
    /// itself, I/O failures.
    pub fn rename(&self, from: &RelPath, to: &RelPath) -> Result<(), FileError> {
        let (f, t) = (from.as_str(), to.as_str());
        self.root
            .symlink_metadata(f)
            .map_err(|e| FileError::io(f, e))?;
        if t.strip_prefix(f).is_some_and(|rest| rest.starts_with('/')) {
            return Err(FileError::InvalidPath(format!(
                "\"{f}\" can't be moved into itself."
            )));
        }
        if self.root.symlink_metadata(t).is_ok() {
            return Err(FileError::AlreadyExists(format!("\"{t}\" already exists.")));
        }
        if let Some(parent) = to.parent() {
            self.root
                .create_dir_all(parent)
                .map_err(|e| FileError::io(parent, e))?;
        }
        self.root
            .rename(f, &self.root, t)
            .map_err(|e| FileError::io(f, e))?;
        history::rename(self, from, to)
    }
}

/// Checks `pre` against the current content (`None`: no file). `verb` names
/// the change in the 428 message.
pub(super) fn check(
    path: &RelPath,
    current: Option<&[u8]>,
    pre: &Precondition,
    verb: &str,
) -> Result<(), FileError> {
    let p = path.as_str();
    let Some(cur) = current else {
        return match pre.if_match {
            Some(_) => Err(FileError::PreconditionFailed(format!(
                "\"{p}\" was deleted since you read it."
            ))),
            None => Ok(()),
        };
    };
    let tag = etag(cur);
    if let Some(n) = &pre.if_none_match
        && !n.precondition_passes(&tag)
    {
        return Err(FileError::PreconditionFailed(format!(
            "\"{p}\" already exists."
        )));
    }
    match &pre.if_match {
        None => Err(FileError::PreconditionRequired(format!(
            "To {verb} \"{p}\", send the ETag you read in If-Match."
        ))),
        Some(m) if !m.precondition_passes(&tag) => Err(FileError::PreconditionFailed(format!(
            "\"{p}\" was changed since you read it; reload it and apply your edit again."
        ))),
        Some(_) => Ok(()),
    }
}

/// Appends the visible entries under `dir` (whose path is `prefix`) to `out`.
fn walk(dir: &Dir, prefix: &str, out: &mut Vec<Entry>) -> Result<(), FileError> {
    let at = if prefix.is_empty() { "." } else { prefix };
    for entry in dir.entries().map_err(|e| FileError::io(at, e))? {
        let entry = entry.map_err(|e| FileError::io(at, e))?;
        let name = entry.file_name().to_string_lossy().into_owned();
        if name.starts_with('.') {
            continue;
        }
        let path = if prefix.is_empty() {
            name
        } else {
            format!("{prefix}/{name}")
        };
        let kind = entry.file_type().map_err(|e| FileError::io(&path, e))?;
        if kind.is_dir() {
            let sub = entry.open_dir().map_err(|e| FileError::io(&path, e))?;
            out.push(Entry {
                path: path.clone(),
                kind: "folder",
                size: None,
            });
            walk(&sub, &path, out)?;
        } else if kind.is_file() {
            let size = entry.metadata().map_err(|e| FileError::io(&path, e))?.len();
            out.push(Entry {
                path,
                kind: "file",
                size: Some(size),
            });
        }
    }
    Ok(())
}
