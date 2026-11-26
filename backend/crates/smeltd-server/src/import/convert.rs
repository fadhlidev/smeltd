//! The bridge to `smeltd-import-pentaho`: runs the importer, checks every
//! produced file with the engine (as `smeltd import` does) and turns the
//! importer's types into the API's.

use axum::http::StatusCode;
use smeltd_core::{Diagnostic, Diagnostics};
use smeltd_engine::Registry;
use smeltd_import_pentaho::{
    Code, Entry, FileKind, ImportError, Level, Limits, OutputFile, Source, import,
};

use super::{
    Converted, ImportCode, ImportEntry, ImportFileKind, ImportLevel, ImportLimits, ImportedFile,
};
use crate::error::ApiError;

/// Converts `sources` (`(path, bytes)`) within `limits` and checks the
/// results. Blocking: call it off the async runtime.
///
/// # Errors
/// 413 `too_large` over the limits; 400 `nothing_to_import` /
/// `invalid_upload` for an upload that holds nothing usable.
pub(super) fn run(
    sources: Vec<(String, Vec<u8>)>,
    limits: ImportLimits,
) -> Result<Converted, ApiError> {
    let sources = sources
        .into_iter()
        .map(|(path, bytes)| Source::new(path, bytes))
        .collect();
    let limits = Limits {
        max_files: limits.max_files,
        max_bytes: limits.max_bytes,
    };
    let done = import(sources, limits).map_err(|e| failure(&e))?;
    let reg = Registry::builtin();
    let files = done.files.into_iter().map(|f| file(&reg, f)).collect();
    let report = done.report.entries().iter().map(entry).collect();
    Ok(Converted { files, report })
}

/// The API answer for an upload the importer refused as a whole.
fn failure(e: &ImportError) -> ApiError {
    let (status, code) = match e {
        ImportError::TooBig { .. } => (StatusCode::PAYLOAD_TOO_LARGE, "too_large"),
        ImportError::Empty { .. } => (StatusCode::BAD_REQUEST, "nothing_to_import"),
        _ => (StatusCode::BAD_REQUEST, "invalid_upload"),
    };
    let message = e.to_string();
    let issues = e
        .detail()
        .map(|d| Diagnostics::from(Diagnostic::error(message.clone()).with_detail(d)));
    ApiError {
        status,
        code,
        message,
        issues,
    }
}

/// `f` as the API shows it, with the engine's problems in it.
fn file(reg: &Registry, f: OutputFile) -> ImportedFile {
    let issues = if f.kind == FileKind::Connection {
        match smeltd_spec::connection::parse_connection_file(&f.content) {
            Ok(map) => smeltd_engine::connections::check_written(&map),
            Err(ds) => ds,
        }
    } else {
        reg.check_source(&f.content).1
    };
    ImportedFile {
        path: f.path,
        kind: kind(f.kind),
        source: f.source,
        content: f.content,
        exists: false,
        issues,
    }
}

/// The API's name for a file kind.
fn kind(k: FileKind) -> ImportFileKind {
    match k {
        FileKind::Pipeline => ImportFileKind::Pipeline,
        FileKind::Workflow => ImportFileKind::Workflow,
        FileKind::Connection => ImportFileKind::Connection,
    }
}

/// One report entry as the API shows it.
fn entry(e: &Entry) -> ImportEntry {
    ImportEntry {
        level: match e.level {
            Level::Info => ImportLevel::Info,
            Level::Warning => ImportLevel::Warning,
            Level::Error => ImportLevel::Error,
        },
        code: match e.code {
            Code::Converted => ImportCode::Converted,
            Code::Placeholder => ImportCode::Placeholder,
            Code::Skipped => ImportCode::Skipped,
            Code::DroppedSetting => ImportCode::DroppedSetting,
            Code::ChangedSetting => ImportCode::ChangedSetting,
            Code::UnresolvedReference => ImportCode::UnresolvedReference,
            Code::SecretReference => ImportCode::SecretReference,
        },
        source: e.source.clone(),
        step: e.step.clone(),
        id: e.id.clone(),
        message: e.message.clone(),
        detail: e.detail.clone(),
    }
}
