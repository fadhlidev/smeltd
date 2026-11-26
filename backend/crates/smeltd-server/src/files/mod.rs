//! File API over the served project folder: tree, read, write with ETags,
//! rename, delete, and revision list/read/diff/restore.
//!
//! Routes under `/api/v1` (`{path}` is project-relative, `a/b.yaml`):
//! - `GET /files`: every file and folder (`{ "files": [...] }`)
//! - `GET /files/{path}`: raw content, `ETag` header; `If-None-Match` gives 304
//! - `PUT /files/{path}`: write raw body. Overwriting needs `If-Match`;
//!   `If-None-Match: *` makes it create-only. 201 created, 200 replaced.
//! - `PATCH /files/{path}` `{ "to": "new/path" }`: rename or move, never
//!   overwrites
//! - `DELETE /files/{path}[?recursive=true]`: files need `If-Match`
//! - `GET /history/{path}`: revisions, newest first (also for deleted files)
//! - `GET /history/{path}?revision=ID`: content of one revision
//! - `GET /diff/{path}?from=ID[&to=ID]`: unified diff (`to` defaults to the
//!   current file; a deleted file diffs against empty)
//! - `POST /restore/{path}?revision=ID`: write a revision back (same
//!   `If-Match` rule as `PUT`)
//!
//! Files on disk are the source of truth: an ETag is the content hash, so
//! edits made in a text editor or by `git pull` show up as changes too.

mod api;
mod error;
mod history;
mod path;
mod store;
#[cfg(test)]
pub(crate) mod tests;

use std::sync::Arc;

use axum::http::HeaderMap;
use headers::HeaderMapExt;

pub use api::{FileDiff, FileTree, Moved, RevisionList, WrittenFile, routes};
pub use error::FileError;
pub use history::Revision;
use path::RelPath;
use store::Store;
pub use store::{Entry, Precondition};

use crate::error::ApiError;

/// Shared state: the project folder and the lock that makes each change
/// (condition check plus write) one step.
#[derive(Debug)]
pub struct Files {
    /// Sandboxed project folder.
    store: Store,
    /// Held for every change; reads don't take it (writes are atomic
    /// renames). Async so git operations that rewrite the working tree
    /// (pull, switch) can hold it across a child process.
    lock: Arc<tokio::sync::Mutex<()>>,
}

impl Files {
    /// Opens the project folder `dir` for the file API.
    ///
    /// # Errors
    /// The folder can't be opened.
    pub fn open(dir: &std::path::Path) -> std::io::Result<Self> {
        Ok(Self {
            store: Store::open(dir)?,
            lock: Arc::default(),
        })
    }

    /// Runs `f` on a blocking thread (file I/O), holding the change lock
    /// when `change`.
    async fn run<T: Send + 'static>(
        self: &Arc<Self>,
        change: bool,
        f: impl FnOnce(&Store) -> Result<T, FileError> + Send + 'static,
    ) -> Result<T, ApiError> {
        let me = Arc::clone(self);
        let guard = match change {
            true => Some(Arc::clone(&self.lock).lock_owned().await),
            false => None,
        };
        let job = tokio::task::spawn_blocking(move || {
            let _guard = guard;
            f(&me.store)
        });
        match job.await {
            Ok(r) => r.map_err(ApiError::from),
            Err(e) => Err(FileError::Io(std::io::Error::other(e)).into()),
        }
    }
}

impl Files {
    /// Holds the change lock until the guard drops, so no file API change
    /// interleaves with a git operation that rewrites the working tree.
    pub(crate) async fn exclusive(&self) -> tokio::sync::OwnedMutexGuard<()> {
        Arc::clone(&self.lock).lock_owned().await
    }

    /// Current content of the project file `raw`, `None` when it doesn't
    /// exist. Same path rules and sandbox as `GET /files/{path}`.
    pub(crate) async fn read_opt(self: &Arc<Self>, raw: &str) -> Result<Option<Vec<u8>>, ApiError> {
        let path = RelPath::parse(raw)?;
        self.run(false, move |s| s.read_opt(&path)).await
    }

    /// Every file and folder of the project, like `GET /files`.
    pub(crate) async fn entries(self: &Arc<Self>) -> Result<Vec<Entry>, ApiError> {
        self.run(false, |s| s.list()).await
    }

    /// Content of the project file `raw` and its ETag text, like
    /// `GET /files/{path}`.
    pub(crate) async fn read_tagged(
        self: &Arc<Self>,
        raw: &str,
    ) -> Result<(Vec<u8>, String), ApiError> {
        let path = RelPath::parse(raw)?;
        let (bytes, _) = self.run(false, move |s| s.read(&path)).await?;
        let tag = store::etag_text(&bytes);
        Ok((bytes, tag))
    }

    /// Writes the project file `raw` under the rules of `PUT /files/{path}`
    /// (overwriting needs `If-Match`); whether it was created and the new
    /// ETag text.
    pub(crate) async fn put(
        self: &Arc<Self>,
        raw: &str,
        bytes: Vec<u8>,
        pre: Precondition,
    ) -> Result<(bool, String), ApiError> {
        let path = RelPath::parse(raw)?;
        let w = self
            .run(true, move |s| s.write(&path, &bytes, &pre))
            .await?;
        Ok((w.created, w.etag_text))
    }

    /// Writes every `(path, bytes)` of `files` in one step under the change
    /// lock. Without `overwrite` nothing is written when one of them
    /// exists (409 naming them all); with it, existing files are replaced
    /// and their old content kept as a revision. A failure part-way (disk
    /// full) leaves the files written before it.
    ///
    /// # Errors
    /// 400 for a bad path, 409 for existing files without `overwrite`,
    /// I/O failures.
    pub(crate) async fn put_all(
        self: &Arc<Self>,
        files: Vec<(String, Vec<u8>)>,
        overwrite: bool,
    ) -> Result<Vec<WrittenFile>, ApiError> {
        let parsed = files
            .into_iter()
            .map(|(raw, bytes)| Ok((RelPath::parse(&raw)?, bytes)))
            .collect::<Result<Vec<_>, FileError>>()?;
        self.run(true, move |s| {
            let mut exists = Vec::with_capacity(parsed.len());
            for (path, _) in &parsed {
                exists.push(s.read_opt(path)?.is_some());
            }
            if !overwrite {
                let taken: Vec<&str> = parsed
                    .iter()
                    .zip(&exists)
                    .filter(|(_, e)| **e)
                    .map(|((p, _), _)| p.as_str())
                    .collect();
                if !taken.is_empty() {
                    return Err(FileError::AlreadyExists(format!(
                        "Nothing was written: these files already exist: {}. Turn on overwrite to replace them.",
                        taken.join(", ")
                    )));
                }
            }
            let mut out = Vec::with_capacity(parsed.len());
            for ((path, bytes), existed) in parsed.iter().zip(exists) {
                let pre = Precondition {
                    if_match: existed.then(headers::IfMatch::any),
                    if_none_match: None,
                };
                let w = s.write(path, bytes, &pre)?;
                out.push(WrittenFile {
                    path: path.as_str().to_owned(),
                    etag: w.etag_text,
                    size: w.size,
                });
            }
            Ok(out)
        })
        .await
    }

    /// Deletes the project file `raw` under the rules of
    /// `DELETE /files/{path}` (needs `If-Match`).
    pub(crate) async fn remove(
        self: &Arc<Self>,
        raw: &str,
        pre: Precondition,
    ) -> Result<(), ApiError> {
        let path = RelPath::parse(raw)?;
        self.run(true, move |s| s.delete(&path, &pre, false)).await
    }
}

/// Unified diff of `old` to `new` for the project file `path`, the format
/// the revision diff uses (shared with the git feature).
pub(crate) fn unified_diff(path: &str, old: &[u8], new: &[u8]) -> Result<String, ApiError> {
    Ok(history::diff(&RelPath::parse(path)?, old, new))
}

/// Checks a project-relative path by the file API rules (400 when broken).
pub(crate) fn check_path(raw: &str) -> Result<(), ApiError> {
    RelPath::parse(raw).map(|_| ()).map_err(ApiError::from)
}

/// Reads `If-Match` and `If-None-Match`. Malformed entries in the lists
/// match nothing (the `headers` crate parses leniently), so a garbled
/// `If-Match` fails the change with 412 instead of letting it through.
pub(crate) fn precondition(headers: &HeaderMap) -> Precondition {
    Precondition {
        if_match: headers.typed_get(),
        if_none_match: headers.typed_get(),
    }
}

/// ETag text of `content`, for tests that edit files outside the API.
#[cfg(test)]
pub(crate) fn store_etag(content: &str) -> String {
    store::etag_text(content.as_bytes())
}
