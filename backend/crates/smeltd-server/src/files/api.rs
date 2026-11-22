//! HTTP handlers of the file API (see the module docs of [`super`] for the
//! route list). Paths are `{*path}` wildcards, so a path may hold `/`.

use std::sync::Arc;

use axum::Json;
use axum::body::Bytes;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use headers::HeaderMapExt;
use serde::{Deserialize, Serialize};
use utoipa::{IntoParams, ToSchema};
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;

use super::path::RelPath;
use super::store::{self, Entry, etag};
use super::{FileError, Files, Revision, history, precondition};
use crate::error::ApiError;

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

/// Answer of `GET /files`.
#[derive(Debug, Serialize, ToSchema)]
pub struct FileTree {
    /// Every file and folder, sorted by path.
    pub files: Vec<Entry>,
}

/// `GET /files`: the project tree.
#[utoipa::path(get, path = "/files", tag = "files", operation_id = "list_files",
    responses((status = 200, body = FileTree)))]
async fn tree(State(files): State<Arc<Files>>) -> Result<Json<FileTree>, ApiError> {
    let files = files.run(false, |s| s.list()).await?;
    Ok(Json(FileTree { files }))
}

/// `GET /files/{path}`: content and ETag; 304 when `If-None-Match` holds it.
#[utoipa::path(get, path = "/files/{*path}", tag = "files", operation_id = "read_file",
    params(("path" = String, Path, description = "Project-relative path."),
        ("If-None-Match" = Option<String>, Header, description = "ETag from the last read.")),
    responses(
        (status = 200, description = "The raw content, with its `ETag` header.",
            content((String = "text/plain"), (Vec<u8> = "application/octet-stream"))),
        (status = 304, description = "Unchanged since the read with this ETag.")))]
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

/// Answer of a write: where, which ETag (also sent as header) and how big.
#[derive(Debug, Serialize, ToSchema)]
pub struct WrittenFile {
    /// Project-relative path written.
    pub path: String,
    /// ETag of the new content; send it as `If-Match` with the next change.
    pub etag: String,
    /// Size of the new content in bytes.
    pub size: u64,
}

/// JSON answer for a write: 201 when created, 200 when replaced.
fn written(path: &str, w: store::Written) -> Response {
    let status = if w.created {
        StatusCode::CREATED
    } else {
        StatusCode::OK
    };
    let body = WrittenFile {
        path: path.to_owned(),
        etag: w.etag_text,
        size: w.size,
    };
    let mut res = (status, Json(body)).into_response();
    res.headers_mut().typed_insert(w.etag);
    res
}

/// `PUT /files/{path}`: saves the body.
#[utoipa::path(put, path = "/files/{*path}", tag = "files", operation_id = "write_file",
    params(("path" = String, Path, description = "Project-relative path."),
        ("If-Match" = Option<String>, Header, description = "ETag from the last read; needed to overwrite."),
        ("If-None-Match" = Option<String>, Header, description = "`*` makes the write create-only.")),
    request_body(content = Vec<u8>, content_type = "application/octet-stream",
        description = "The new raw content."),
    responses((status = 200, body = WrittenFile, description = "Replaced."),
        (status = 201, body = WrittenFile, description = "Created.")))]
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
#[derive(Debug, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct Move {
    /// New project-relative path.
    to: String,
}

/// Answer of `PATCH /files/{path}`.
#[derive(Debug, Serialize, ToSchema)]
pub struct Moved {
    /// Old project-relative path.
    pub from: String,
    /// New project-relative path.
    pub to: String,
}

/// `PATCH /files/{path}`: renames or moves the file or folder.
#[utoipa::path(patch, path = "/files/{*path}", tag = "files", operation_id = "move_file",
    params(("path" = String, Path, description = "Project-relative path.")),
    request_body = Move,
    responses((status = 200, body = Moved)))]
async fn rename(
    State(files): State<Arc<Files>>,
    Path(raw): Path<String>,
    Json(m): Json<Move>,
) -> Result<Json<Moved>, ApiError> {
    let from = RelPath::parse(&raw)?;
    let to = RelPath::parse(&m.to)?;
    files.run(true, move |s| s.rename(&from, &to)).await?;
    Ok(Json(Moved {
        from: raw,
        to: m.to,
    }))
}

/// Query of `DELETE /files/{path}`.
#[derive(Debug, Default, Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
struct DeleteQuery {
    /// Also delete a folder's files.
    #[serde(default)]
    recursive: bool,
}

/// `DELETE /files/{path}`: removes the file or folder; 204.
#[utoipa::path(delete, path = "/files/{*path}", tag = "files", operation_id = "delete_file",
    params(("path" = String, Path, description = "Project-relative path."),
        ("If-Match" = Option<String>, Header, description = "ETag from the last read; needed for files."),
        DeleteQuery),
    responses((status = 204, description = "Deleted.")))]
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
#[derive(Debug, Default, Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
struct RevisionQuery {
    /// Revision id.
    revision: Option<String>,
}

/// Answer of `GET /history/{path}` without `revision`.
#[derive(Debug, Serialize, ToSchema)]
pub struct RevisionList {
    /// Project-relative path.
    pub path: String,
    /// Its revisions, newest first.
    pub revisions: Vec<Revision>,
}

/// `GET /history/{path}`: revision list, or one revision's content.
#[utoipa::path(get, path = "/history/{*path}", tag = "files", operation_id = "file_history",
    params(("path" = String, Path, description = "Project-relative path (also of a deleted file)."),
        RevisionQuery),
    responses((status = 200,
        description = "The revision list, or with `revision` that revision's raw content.",
        content((RevisionList = "application/json"), (String = "text/plain"),
            (Vec<u8> = "application/octet-stream")))))]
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
            let revisions = files.run(false, move |s| history::list(s, &path)).await?;
            Ok(Json(RevisionList {
                path: raw,
                revisions,
            })
            .into_response())
        }
    }
}

/// Query of `GET /diff/{path}`.
#[derive(Debug, Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
struct DiffQuery {
    /// Old side: a revision id.
    from: String,
    /// New side: a revision id; the current file when absent.
    to: Option<String>,
}

/// Answer of a diff.
#[derive(Debug, Serialize, ToSchema)]
pub struct FileDiff {
    /// Project-relative path.
    pub path: String,
    /// Unified diff, empty when both sides are equal.
    pub diff: String,
}

/// `GET /diff/{path}`: unified diff between two versions.
#[utoipa::path(get, path = "/diff/{*path}", tag = "files", operation_id = "diff_file",
    params(("path" = String, Path, description = "Project-relative path."), DiffQuery),
    responses((status = 200, body = FileDiff)))]
async fn diff(
    State(files): State<Arc<Files>>,
    Path(raw): Path<String>,
    Query(q): Query<DiffQuery>,
) -> Result<Json<FileDiff>, ApiError> {
    let path = RelPath::parse(&raw)?;
    let diff = files
        .run(false, move |s| {
            let old = history::read(s, &path, &q.from)?;
            let new = match &q.to {
                Some(id) => history::read(s, &path, id)?,
                None => s.read_opt(&path)?.unwrap_or_default(),
            };
            Ok(history::diff(&path, &old, &new))
        })
        .await?;
    Ok(Json(FileDiff { path: raw, diff }))
}

/// `POST /restore/{path}?revision=ID`: writes the revision back as the
/// current file.
#[utoipa::path(post, path = "/restore/{*path}", tag = "files", operation_id = "restore_file",
    params(("path" = String, Path, description = "Project-relative path."),
        ("If-Match" = Option<String>, Header, description = "ETag from the last read; needed to overwrite."),
        RevisionQuery),
    responses((status = 200, body = WrittenFile, description = "Replaced."),
        (status = 201, body = WrittenFile, description = "Created again.")))]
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

/// Routes mounted under `/api/v1`.
pub fn routes(files: Arc<Files>) -> OpenApiRouter {
    OpenApiRouter::new()
        .routes(routes!(tree))
        .routes(routes!(read, write, rename, delete))
        .routes(routes!(history_get))
        .routes(routes!(diff))
        .routes(routes!(restore))
        .with_state(files)
}
