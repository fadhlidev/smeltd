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

mod error;
mod history;
mod path;
mod store;
#[cfg(test)]
pub(crate) mod tests;

use std::sync::Arc;

use axum::Json;
use axum::Router;
use axum::body::Bytes;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use headers::HeaderMapExt;
use serde::Deserialize;
use serde_json::json;

pub use error::FileError;
use path::RelPath;
pub use store::{Entry, Precondition};
use store::{Store, etag};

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

/// `Content-Type` for a file: text when it is UTF-8, bytes otherwise.
fn content_type(bytes: &[u8]) -> &'static str {
    if std::str::from_utf8(bytes).is_ok() {
        "text/plain; charset=utf-8"
    } else {
        "application/octet-stream"
    }
}

/// Raw file body with its ETag.
fn file_response(bytes: Vec<u8>) -> Response {
    let tag = etag(&bytes);
    let mut res = ([(header::CONTENT_TYPE, content_type(&bytes))], bytes).into_response();
    res.headers_mut().typed_insert(tag);
    res
}

/// `GET /files`: the project tree.
async fn tree(State(files): State<Arc<Files>>) -> Result<Json<serde_json::Value>, ApiError> {
    let list = files.run(false, |s| s.list()).await?;
    Ok(Json(json!({ "files": list })))
}

/// `GET /files/{path}`: content and ETag; 304 when `If-None-Match` holds it.
async fn read(
    State(files): State<Arc<Files>>,
    Path(raw): Path<String>,
    headers: HeaderMap,
) -> Result<Response, ApiError> {
    let path = RelPath::parse(&raw)?;
    let pre = precondition(&headers);
    let (bytes, tag) = files.run(false, move |s| s.read(&path)).await?;
    if pre
        .if_none_match
        .is_some_and(|n| !n.precondition_passes(&tag))
    {
        let mut res = StatusCode::NOT_MODIFIED.into_response();
        res.headers_mut().typed_insert(tag);
        return Ok(res);
    }
    Ok(file_response(bytes))
}

/// JSON answer for a write: path, ETag (also as header) and size.
fn written(path: &str, w: store::Written) -> Response {
    let status = if w.created {
        StatusCode::CREATED
    } else {
        StatusCode::OK
    };
    let body = json!({ "path": path, "etag": w.etag_text, "size": w.size });
    let mut res = (status, Json(body)).into_response();
    res.headers_mut().typed_insert(w.etag);
    res
}

/// `PUT /files/{path}`: saves the body.
async fn write(
    State(files): State<Arc<Files>>,
    Path(raw): Path<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response, ApiError> {
    let path = RelPath::parse(&raw)?;
    let pre = precondition(&headers);
    let w = files
        .run(true, move |s| s.write(&path, &body, &pre))
        .await?;
    Ok(written(&raw, w))
}

/// Body of `PATCH /files/{path}`.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Move {
    /// New project-relative path.
    to: String,
}

/// `PATCH /files/{path}`: renames or moves the file or folder.
async fn rename(
    State(files): State<Arc<Files>>,
    Path(raw): Path<String>,
    Json(m): Json<Move>,
) -> Result<Json<serde_json::Value>, ApiError> {
    let from = RelPath::parse(&raw)?;
    let to = RelPath::parse(&m.to)?;
    files.run(true, move |s| s.rename(&from, &to)).await?;
    Ok(Json(json!({ "from": raw, "to": m.to })))
}

/// Query of `DELETE /files/{path}`.
#[derive(Debug, Default, Deserialize)]
struct DeleteQuery {
    /// Also delete a folder's files.
    #[serde(default)]
    recursive: bool,
}

/// `DELETE /files/{path}`: removes the file or folder; 204.
async fn delete(
    State(files): State<Arc<Files>>,
    Path(raw): Path<String>,
    Query(q): Query<DeleteQuery>,
    headers: HeaderMap,
) -> Result<StatusCode, ApiError> {
    let path = RelPath::parse(&raw)?;
    let pre = precondition(&headers);
    files
        .run(true, move |s| s.delete(&path, &pre, q.recursive))
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

/// Query naming one revision.
#[derive(Debug, Default, Deserialize)]
struct RevisionQuery {
    /// Revision id.
    revision: Option<String>,
}

/// `GET /history/{path}`: revision list, or one revision's content.
async fn history_get(
    State(files): State<Arc<Files>>,
    Path(raw): Path<String>,
    Query(q): Query<RevisionQuery>,
) -> Result<Response, ApiError> {
    let path = RelPath::parse(&raw)?;
    match q.revision {
        Some(id) => {
            let bytes = files
                .run(false, move |s| history::read(s, &path, &id))
                .await?;
            Ok(file_response(bytes))
        }
        None => {
            let revs = files.run(false, move |s| history::list(s, &path)).await?;
            Ok(Json(json!({ "path": raw, "revisions": revs })).into_response())
        }
    }
}

/// Query of `GET /diff/{path}`.
#[derive(Debug, Deserialize)]
struct DiffQuery {
    /// Old side: a revision id.
    from: String,
    /// New side: a revision id; the current file when absent.
    to: Option<String>,
}

/// `GET /diff/{path}`: unified diff between two versions.
async fn diff(
    State(files): State<Arc<Files>>,
    Path(raw): Path<String>,
    Query(q): Query<DiffQuery>,
) -> Result<Json<serde_json::Value>, ApiError> {
    let path = RelPath::parse(&raw)?;
    let text = files
        .run(false, move |s| {
            let old = history::read(s, &path, &q.from)?;
            let new = match &q.to {
                Some(id) => history::read(s, &path, id)?,
                None => s.read_opt(&path)?.unwrap_or_default(),
            };
            Ok(history::diff(&path, &old, &new))
        })
        .await?;
    Ok(Json(json!({ "path": raw, "diff": text })))
}

/// `POST /restore/{path}?revision=ID`: writes the revision back as the
/// current file.
async fn restore(
    State(files): State<Arc<Files>>,
    Path(raw): Path<String>,
    Query(q): Query<RevisionQuery>,
    headers: HeaderMap,
) -> Result<Response, ApiError> {
    let path = RelPath::parse(&raw)?;
    let pre = precondition(&headers);
    let id = q.revision.ok_or_else(|| {
        FileError::InvalidPath("Name the revision to restore with ?revision=ID.".into())
    })?;
    let w = files
        .run(true, move |s| {
            let bytes = history::read(s, &path, &id)?;
            s.write(&path, &bytes, &pre)
        })
        .await?;
    Ok(written(&raw, w))
}

/// ETag text of `content`, for tests that edit files outside the API.
#[cfg(test)]
pub(crate) fn store_etag(content: &str) -> String {
    store::etag_text(content.as_bytes())
}

/// Routes mounted under `/api/v1`.
pub fn routes(files: Arc<Files>) -> Router {
    Router::new()
        .route("/files", get(tree))
        .route(
            "/files/{*path}",
            get(read).put(write).patch(rename).delete(delete),
        )
        .route("/history/{*path}", get(history_get))
        .route("/diff/{*path}", get(diff))
        .route("/restore/{*path}", axum::routing::post(restore))
        .with_state(files)
}
