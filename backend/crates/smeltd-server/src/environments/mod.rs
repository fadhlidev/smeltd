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

use axum::Json;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use smeltd_core::{Diagnostic, Diagnostics, KeyPath};
use smeltd_spec::env_file::parse_env_file;
use smeltd_spec::vars::is_identifier;
use utoipa::ToSchema;
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;

use crate::error::ApiError;
use crate::files::{Files, precondition};
use crate::names::{checked, yaml_files};

/// Folder of environment files.
const DIR: &str = "env";

/// The project file of environment `name`.
fn file_of(name: &str) -> String {
    format!("{DIR}/{name}.yaml")
}

/// Answer of `GET /environments`.
#[derive(Debug, Serialize, ToSchema)]
pub struct EnvironmentList {
    /// Environment names, sorted.
    pub environments: Vec<String>,
}

/// `GET /environments`: names of the environments, sorted.
#[utoipa::path(get, path = "/environments", tag = "environments", operation_id = "list_environments",
    responses((status = 200, body = EnvironmentList)))]
async fn list(State(files): State<Arc<Files>>) -> Result<Json<EnvironmentList>, ApiError> {
    let environments = yaml_files(&files, DIR).await?;
    Ok(Json(EnvironmentList { environments }))
}

/// Answer of `GET /environments/{name}`.
#[derive(Debug, Serialize, ToSchema)]
pub struct Environment {
    /// Environment name.
    pub name: String,
    /// Variable names and values; `null` when the file can't be read.
    #[schema(value_type = Option<Object>)]
    pub vars: Option<BTreeMap<String, Value>>,
    /// ETag of the file; send it as `If-Match` to save or delete.
    pub etag: String,
    /// What is wrong with the file, with lines.
    pub problems: Diagnostics,
}

/// `GET /environments/{name}`: its variables (`null` when the file can't
/// be read), ETag and problems with lines.
#[utoipa::path(get, path = "/environments/{name}", tag = "environments", operation_id = "get_environment",
    params(("name" = String, Path, description = "Environment name.")),
    responses((status = 200, body = Environment)))]
async fn read(
    State(files): State<Arc<Files>>,
    Path(name): Path<String>,
) -> Result<Json<Environment>, ApiError> {
    let name = checked("environment", &name)?;
    let (bytes, etag) = files.read_tagged(&file_of(name)).await?;
    let (vars, problems) = match parse_env_file(&String::from_utf8_lossy(&bytes)) {
        Ok(vars) => (Some(vars), Diagnostics::new()),
        Err(ds) => (None, ds),
    };
    Ok(Json(Environment {
        name: name.to_owned(),
        vars,
        etag,
        problems,
    }))
}

/// Body of `PUT /environments/{name}`.
#[derive(Debug, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct SaveEnvironment {
    /// Variable names and their values.
    #[schema(value_type = Object)]
    vars: BTreeMap<String, Value>,
}

/// Answer of `PUT /environments/{name}`.
#[derive(Debug, Serialize, ToSchema)]
pub struct SavedEnvironment {
    /// Environment name.
    pub name: String,
    /// ETag of the new file.
    pub etag: String,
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
#[utoipa::path(put, path = "/environments/{name}", tag = "environments", operation_id = "save_environment",
    params(("name" = String, Path, description = "Environment name."),
        ("If-Match" = Option<String>, Header, description = "ETag from the last read; needed to replace.")),
    request_body = SaveEnvironment,
    responses((status = 200, body = SavedEnvironment, description = "Replaced."),
        (status = 201, body = SavedEnvironment, description = "Created.")))]
async fn save(
    State(files): State<Arc<Files>>,
    Path(name): Path<String>,
    headers: HeaderMap,
    Json(body): Json<SaveEnvironment>,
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
    let saved = SavedEnvironment {
        name: name.to_owned(),
        etag,
    };
    Ok((status, Json(saved)).into_response())
}

/// `DELETE /environments/{name}`: 204 once removed (its revisions stay).
#[utoipa::path(delete, path = "/environments/{name}", tag = "environments", operation_id = "delete_environment",
    params(("name" = String, Path, description = "Environment name."),
        ("If-Match" = Option<String>, Header, description = "ETag from the last read.")),
    responses((status = 204, description = "Deleted.")))]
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
pub fn routes(files: Arc<Files>) -> OpenApiRouter {
    OpenApiRouter::new()
        .routes(routes!(list))
        .routes(routes!(read, save, remove))
        .with_state(files)
}
