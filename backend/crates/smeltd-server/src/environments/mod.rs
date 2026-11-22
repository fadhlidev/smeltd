//! Environment API: the project's `env/<name>.yaml` files, each a flat
//! mapping of variable names to values (`dev`, `prod`, ...).
//!
//! Routes under `/api/v1`:
//! - `GET /environments`: names of every environment
//! - `GET /environments/{name}`: its variables, ETag and problems
//! - `PUT /environments/{name}` `{ "vars": {...} }`: checked, then saved
//!   as YAML. Replacing needs `If-Match`, like `PUT /files`.
//! - `DELETE /environments/{name}`: needs `If-Match`
//!
//! Secrets don't belong here: keep them in the secret store and write
//! `${secret:NAME}` where they are used.

#[cfg(test)]
mod tests;

use std::collections::BTreeMap;
use std::sync::Arc;

use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use serde::Deserialize;
use serde_json::{Value, json};
use smeltd_core::{Diagnostic, Diagnostics, KeyPath};
use smeltd_spec::env_file::parse_env_file;
use smeltd_spec::vars::is_identifier;

use crate::error::ApiError;
use crate::files::{Files, precondition};
use crate::names::{checked, yaml_files};

/// Folder of environment files.
const DIR: &str = "env";

/// The project file of environment `name`.
fn file_of(name: &str) -> String {
    format!("{DIR}/{name}.yaml")
}

/// `GET /environments`: names of the environments, sorted.
async fn list(State(files): State<Arc<Files>>) -> Result<Json<Value>, ApiError> {
    let names = yaml_files(&files, DIR).await?;
    Ok(Json(json!({ "environments": names })))
}

/// `GET /environments/{name}`: its variables (`null` when the file can't
/// be read), ETag and problems with lines.
async fn read(
    State(files): State<Arc<Files>>,
    Path(name): Path<String>,
) -> Result<Json<Value>, ApiError> {
    let name = checked("environment", &name)?;
    let (bytes, etag) = files.read_tagged(&file_of(name)).await?;
    let (vars, problems) = match parse_env_file(&String::from_utf8_lossy(&bytes)) {
        Ok(vars) => (json!(vars), Diagnostics::new()),
        Err(ds) => (Value::Null, ds),
    };
    Ok(Json(json!({
        "name": name,
        "vars": vars,
        "etag": etag,
        "problems": problems,
    })))
}

/// Body of `PUT /environments/{name}`.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Save {
    /// Variable names and their values.
    vars: BTreeMap<String, Value>,
}

/// Every problem of `vars`: names that can't be variables.
fn problems(vars: &BTreeMap<String, Value>) -> Diagnostics {
    vars.keys()
        .filter(|k| !is_identifier(k))
        .map(|k| {
            Diagnostic::error(format!(
                "\"{k}\" can't be used as a variable name. Use letters, digits and \"_\", and don't start with a digit."
            ))
            .at_path(KeyPath::root().key(k))
        })
        .collect()
}

/// `PUT /environments/{name}`: checks `vars` (422 with every problem) and
/// saves them; 201 created or 200 replaced, with the new ETag.
async fn save(
    State(files): State<Arc<Files>>,
    Path(name): Path<String>,
    headers: HeaderMap,
    Json(body): Json<Save>,
) -> Result<Response, ApiError> {
    let name = checked("environment", &name)?;
    let found = problems(&body.vars);
    if let Some(first) = found.first_error() {
        return Err(ApiError {
            status: StatusCode::UNPROCESSABLE_ENTITY,
            code: "invalid_environment",
            message: first.summary.clone(),
            issues: Some(found),
        });
    }
    let text = if body.vars.is_empty() {
        "{}\n".to_owned()
    } else {
        serde_saphyr::to_string(&body.vars).map_err(|e| ApiError {
            status: StatusCode::UNPROCESSABLE_ENTITY,
            code: "invalid_environment",
            message: format!("The environment can't be written as YAML: {e}"),
            issues: None,
        })?
    };
    let (created, etag) = files
        .put(&file_of(name), text.into_bytes(), precondition(&headers))
        .await?;
    let status = if created {
        StatusCode::CREATED
    } else {
        StatusCode::OK
    };
    Ok((status, Json(json!({ "name": name, "etag": etag }))).into_response())
}

/// `DELETE /environments/{name}`: 204 once removed (its revisions stay).
async fn remove(
    State(files): State<Arc<Files>>,
    Path(name): Path<String>,
    headers: HeaderMap,
) -> Result<StatusCode, ApiError> {
    let name = checked("environment", &name)?;
    files.remove(&file_of(name), precondition(&headers)).await?;
    Ok(StatusCode::NO_CONTENT)
}

/// Routes mounted under `/api/v1`.
pub fn routes(files: Arc<Files>) -> Router {
    Router::new()
        .route("/environments", get(list))
        .route("/environments/{name}", get(read).put(save).delete(remove))
        .with_state(files)
}
