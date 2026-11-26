//! Import API: converts uploaded pipeline (`.ktr`) and workflow (`.kjb`)
//! files of the tool Smeltd replaces, ZIP archives of them and repository
//! `.xml` exports into project files. All conversion lives in the
//! `smeltd-import-pentaho` crate (feature `import`), the same code
//! `smeltd import` runs; without the feature both routes answer 501.
//!
//! Routes under `/api/v1`, each taking `multipart/form-data`:
//! - `POST /import/preview`: converts and returns every file (with its
//!   content, whether it already exists and the engine's check) plus the
//!   report. Writes nothing, so a viewer may call it.
//! - `POST /import/apply`: converts and writes the files. Nothing is
//!   written when one exists, unless `overwrite` is `true`.
//!
//! Form fields: one or more files (their file name, folders included, is
//! the source path), `folder` (project folder the definitions go to;
//! connection files always go to `connections/`) and, for apply,
//! `overwrite`. Limits come from `SMELTD_IMPORT_MAX_FILES` /
//! `SMELTD_IMPORT_MAX_BYTES`.

#[cfg(feature = "import")]
mod convert;
#[cfg(all(test, feature = "import"))]
mod tests;

use std::sync::Arc;

use axum::Json;
use axum::extract::multipart::{MultipartError, MultipartRejection};
use axum::extract::{DefaultBodyLimit, Multipart, State};
use axum::http::StatusCode;
use serde::Serialize;
use smeltd_core::{Diagnostic, Diagnostics};
use utoipa::ToSchema;
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;

use crate::error::ApiError;
use crate::files::{self, Files, WrittenFile};

/// How much one import may read (env `SMELTD_IMPORT_MAX_FILES`,
/// `SMELTD_IMPORT_MAX_BYTES`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ImportLimits {
    /// Most definition files in one upload, archives unpacked.
    pub max_files: usize,
    /// Most bytes in one upload, archives counted unpacked. Also bounds
    /// the request body.
    pub max_bytes: u64,
}

impl Default for ImportLimits {
    /// 2 000 files and 256 MiB, the same as `smeltd import`.
    fn default() -> Self {
        Self {
            max_files: 2_000,
            max_bytes: 256 * 1024 * 1024,
        }
    }
}

/// Room for multipart boundaries and headers on top of
/// [`ImportLimits::max_bytes`], so an upload right at the limit still fits.
const FORM_OVERHEAD: u64 = 1024 * 1024;

/// What a produced file holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum ImportFileKind {
    /// A `*.pipeline.yaml` file.
    Pipeline,
    /// A `*.workflow.yaml` file.
    Workflow,
    /// A `connections/*.yaml` file.
    Connection,
}

/// One file the import produces.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct ImportedFile {
    /// Project-relative path it goes to.
    pub path: String,
    /// What it holds.
    pub kind: ImportFileKind,
    /// Source file it came from, as uploaded.
    pub source: String,
    /// File content (YAML).
    pub content: String,
    /// A file is already at `path`; applying needs `overwrite`.
    pub exists: bool,
    /// What the engine's check finds in it (empty when it can run).
    pub issues: Diagnostics,
}

/// How much a report entry matters.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum ImportLevel {
    /// Converted as expected.
    Info,
    /// Works but differs from the source; worth a look.
    Warning,
    /// Part of the source could not be imported.
    Error,
}

/// What happened, as a stable code.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum ImportCode {
    /// Became a node or task with the same behaviour.
    Converted,
    /// No counterpart yet: became a `dummy` placeholder.
    Placeholder,
    /// Left out on purpose (e.g. disabled in the source).
    Skipped,
    /// A setting with no counterpart was left out.
    DroppedSetting,
    /// A setting was changed to the closest supported value.
    ChangedSetting,
    /// A file, connection or step named in the source was not found.
    UnresolvedReference,
    /// A password became a `${secret:...}` reference.
    SecretReference,
}

/// One line of the import report.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct ImportEntry {
    /// How much it matters.
    pub level: ImportLevel,
    /// What happened.
    pub code: ImportCode,
    /// Source file (path inside the upload).
    pub source: String,
    /// Step name in the source file, when it is about one step.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub step: Option<String>,
    /// Id of the node or task it became.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    /// One plain sentence, safe to show as-is.
    pub message: String,
    /// Technical detail, for debugging.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
}

/// Answer of `POST /import/preview`.
#[derive(Debug, Serialize, ToSchema)]
pub struct ImportPreview {
    /// Files the import would write.
    pub files: Vec<ImportedFile>,
    /// What happened, step by step.
    pub report: Vec<ImportEntry>,
}

/// Answer of `POST /import/apply`.
#[derive(Debug, Serialize, ToSchema)]
pub struct ImportApplied {
    /// Files written, in the order of the preview.
    pub files: Vec<WrittenFile>,
    /// What happened, step by step.
    pub report: Vec<ImportEntry>,
}

/// The form of `POST /import/preview` (describes the API only).
#[derive(ToSchema)]
#[expect(dead_code, reason = "describes the form in the API document")]
struct PreviewForm {
    /// Files to convert; the file name (folders included) is the source path.
    #[schema(value_type = Vec<String>, format = Binary)]
    file: Vec<Vec<u8>>,
    /// Project folder the definitions go to (default: the project root).
    folder: Option<String>,
}

/// The form of `POST /import/apply` (describes the API only).
#[derive(ToSchema)]
#[expect(dead_code, reason = "describes the form in the API document")]
struct ApplyForm {
    /// Files to convert; the file name (folders included) is the source path.
    #[schema(value_type = Vec<String>, format = Binary)]
    file: Vec<Vec<u8>>,
    /// Project folder the definitions go to (default: the project root).
    folder: Option<String>,
    /// `true` replaces files that already exist.
    overwrite: Option<bool>,
}

/// One uploaded form, read.
#[derive(Debug, Default)]
struct Upload {
    /// `(path, bytes)` of every uploaded file.
    sources: Vec<(String, Vec<u8>)>,
    /// Project folder for the definitions, `""` for the root.
    folder: String,
    /// Replace existing files.
    overwrite: bool,
}

/// A converted upload, before it is checked against the project.
#[derive(Debug)]
pub(crate) struct Converted {
    /// Files with their checks; `exists` not filled in yet.
    pub files: Vec<ImportedFile>,
    /// The report.
    pub report: Vec<ImportEntry>,
}

/// Shared state of the import routes.
#[derive(Debug, Clone)]
struct ImportState {
    /// The project's files.
    files: Arc<Files>,
    /// Upload limits.
    limits: ImportLimits,
}

/// 400 `invalid_upload` with `message`, and `detail` as an issue when
/// there is one.
fn invalid(message: impl Into<String>, detail: Option<String>) -> ApiError {
    let message = message.into();
    ApiError {
        status: StatusCode::BAD_REQUEST,
        code: "invalid_upload",
        issues: detail
            .map(|d| Diagnostics::from(Diagnostic::error(message.clone()).with_detail(d))),
        message,
    }
}

/// The answer for a form that can't be read: 413 `too_large` when the body
/// crossed the limit, else 400 `invalid_upload`.
fn form_error(status: StatusCode, detail: String) -> ApiError {
    if status == StatusCode::PAYLOAD_TOO_LARGE {
        return ApiError {
            status,
            code: "too_large",
            message: "The upload is larger than this server accepts (SMELTD_IMPORT_MAX_BYTES)."
                .into(),
            issues: None,
        };
    }
    invalid(
        "The upload can't be read as a multipart form.",
        Some(detail),
    )
}

/// [`form_error`] for a failure while reading the form.
fn multipart_error(e: &MultipartError) -> ApiError {
    form_error(e.status(), e.body_text())
}

/// Reads every field of the form: files by their file name, `folder` and
/// `overwrite` as text.
///
/// # Errors
/// 400 for a body that isn't a multipart form, an unknown field, a bad
/// `folder` or `overwrite` value, or no file at all; 413 when it is too big.
async fn read_upload(form: Result<Multipart, MultipartRejection>) -> Result<Upload, ApiError> {
    let mut form = form.map_err(|e| form_error(e.status(), e.body_text()))?;
    let mut up = Upload::default();
    while let Some(field) = form.next_field().await.map_err(|e| multipart_error(&e))? {
        if let Some(name) = field.file_name().map(str::to_owned) {
            let bytes = field.bytes().await.map_err(|e| multipart_error(&e))?;
            up.sources.push((name, bytes.to_vec()));
            continue;
        }
        let name = field.name().unwrap_or_default().to_owned();
        let text = field.text().await.map_err(|e| multipart_error(&e))?;
        match name.as_str() {
            "folder" => up.folder = folder(&text)?,
            "overwrite" => {
                up.overwrite = match text.trim() {
                    "true" => true,
                    "false" | "" => false,
                    _ => return Err(invalid("\"overwrite\" must be true or false.", None)),
                }
            }
            _ => {
                return Err(invalid(
                    format!(
                        "The form field \"{name}\" is not known: send files, \"folder\" or \"overwrite\"."
                    ),
                    None,
                ));
            }
        }
    }
    if up.sources.is_empty() {
        return Err(invalid(
            "Choose at least one .ktr, .kjb, repository .xml or .zip file to import.",
            None,
        ));
    }
    Ok(up)
}

/// `raw` as a project folder: trimmed of surrounding slashes, `""` for the
/// root, else checked by the file API's path rules.
///
/// # Errors
/// 400 when it breaks a path rule.
fn folder(raw: &str) -> Result<String, ApiError> {
    let f = raw.trim().trim_matches('/');
    if !f.is_empty() {
        files::check_path(f)?;
    }
    Ok(f.to_owned())
}

/// `path` under `folder`. Connection files stay in `connections/` at the
/// project root, where runs look for them.
fn place(folder: &str, kind: ImportFileKind, path: &str) -> String {
    if folder.is_empty() || kind == ImportFileKind::Connection {
        path.to_owned()
    } else {
        format!("{folder}/{path}")
    }
}

/// Converts the upload on a blocking thread (XML parsing and unzipping are
/// CPU work) and places the files under its folder.
///
/// # Errors
/// As [`convert::run`]; 501 when this build has no importer.
async fn convert_upload(up: &mut Upload, limits: ImportLimits) -> Result<Converted, ApiError> {
    let sources = std::mem::take(&mut up.sources);
    let mut done = run_convert(sources, limits).await?;
    for f in &mut done.files {
        f.path = place(&up.folder, f.kind, &f.path);
    }
    Ok(done)
}

/// [`convert::run`] on a blocking thread.
#[cfg(feature = "import")]
async fn run_convert(
    sources: Vec<(String, Vec<u8>)>,
    limits: ImportLimits,
) -> Result<Converted, ApiError> {
    tokio::task::spawn_blocking(move || convert::run(sources, limits))
        .await
        .map_err(|e| ApiError {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            code: "internal",
            message: format!("The import stopped unexpectedly: {e}"),
            issues: None,
        })?
}

/// 501: this build was made without the importer.
#[cfg(not(feature = "import"))]
async fn run_convert(
    _sources: Vec<(String, Vec<u8>)>,
    _limits: ImportLimits,
) -> Result<Converted, ApiError> {
    Err(smeltd_core::Error::NotImplemented("import (build with the `import` feature)").into())
}

/// Without the importer, converting answers 501.
#[cfg(all(test, not(feature = "import")))]
#[tokio::test]
async fn without_importer_is_501() {
    let e = run_convert(Vec::new(), ImportLimits::default())
        .await
        .expect_err("no importer");
    assert_eq!(e.status, StatusCode::NOT_IMPLEMENTED);
    assert_eq!(e.code, "not_implemented");
}

/// `POST /import/preview`: the files an upload converts to, whether each
/// already exists, the engine's check of each, and the report. Writes
/// nothing.
#[utoipa::path(post, path = "/import/preview", tag = "import", operation_id = "preview_import",
    request_body(content = inline(PreviewForm), content_type = "multipart/form-data"),
    responses(
        (status = 200, body = ImportPreview),
        (status = 400, body = crate::error::ErrorBody, description = "Not a form, no file, or nothing to import."),
        (status = 413, body = crate::error::ErrorBody, description = "Over the upload limits."),
        (status = 501, body = crate::error::ErrorBody, description = "Built without the importer.")))]
async fn preview(
    State(s): State<ImportState>,
    form: Result<Multipart, MultipartRejection>,
) -> Result<Json<ImportPreview>, ApiError> {
    let mut up = read_upload(form).await?;
    let mut done = convert_upload(&mut up, s.limits).await?;
    for f in &mut done.files {
        f.exists = s.files.read_opt(&f.path).await?.is_some();
    }
    Ok(Json(ImportPreview {
        files: done.files,
        report: done.report,
    }))
}

/// `POST /import/apply`: converts the upload and writes every file.
/// Nothing is written when one exists and `overwrite` isn't `true`.
#[utoipa::path(post, path = "/import/apply", tag = "import", operation_id = "apply_import",
    request_body(content = inline(ApplyForm), content_type = "multipart/form-data"),
    responses(
        (status = 201, body = ImportApplied),
        (status = 400, body = crate::error::ErrorBody, description = "Not a form, no file, or nothing to import."),
        (status = 409, body = crate::error::ErrorBody, description = "Files exist and `overwrite` is off; nothing was written."),
        (status = 413, body = crate::error::ErrorBody, description = "Over the upload limits."),
        (status = 501, body = crate::error::ErrorBody, description = "Built without the importer.")))]
async fn apply(
    State(s): State<ImportState>,
    form: Result<Multipart, MultipartRejection>,
) -> Result<(StatusCode, Json<ImportApplied>), ApiError> {
    let mut up = read_upload(form).await?;
    let done = convert_upload(&mut up, s.limits).await?;
    let writes = done
        .files
        .into_iter()
        .map(|f| (f.path, f.content.into_bytes()))
        .collect();
    let files = s.files.put_all(writes, up.overwrite).await?;
    Ok((
        StatusCode::CREATED,
        Json(ImportApplied {
            files,
            report: done.report,
        }),
    ))
}

/// Routes mounted under `/api/v1`, with a body limit of `limits.max_bytes`
/// plus form overhead.
pub fn routes(files: Arc<Files>, limits: ImportLimits) -> OpenApiRouter {
    let body =
        usize::try_from(limits.max_bytes.saturating_add(FORM_OVERHEAD)).unwrap_or(usize::MAX);
    OpenApiRouter::new()
        .routes(routes!(preview))
        .routes(routes!(apply))
        .layer(DefaultBodyLimit::max(body))
        .with_state(ImportState { files, limits })
}
