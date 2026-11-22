//! Connection API: the project's `connections/<name>.yaml` files as
//! structured keys, plus testing a connection, listing its tables and
//! columns, and a first look at one table.
//!
//! Routes under `/api/v1`:
//! - `GET /connections`: every connection file (`name`, `type`, `ok`)
//! - `GET /connections/{name}`: its keys, ETag and problems
//! - `PUT /connections/{name}` `{ "keys": {...} }`: checked, then saved as
//!   YAML. Replacing needs `If-Match`, like `PUT /files`; a plain-text
//!   password is refused (use `${secret:NAME}`).
//! - `DELETE /connections/{name}`: needs `If-Match`
//! - `POST /connections/test` `{ "name" | "keys", "params", "env" }`:
//!   connects and answers `ok` with the server version or the error
//! - `POST /connections/{name}/tables` `{ "params", "env" }`: tables and
//!   their columns
//! - `POST /connections/{name}/preview` `{ "table", "schema", "limit",
//!   "params", "env" }`: first records of a table, as `POST /preview`
//!
//! Values are filled in exactly as a run fills them: `params`, the
//! environment `env`, the process environment and the secret store.
//! Secret values never appear in answers.

mod browse;
#[cfg(test)]
mod tests;
mod yaml;

use std::collections::BTreeMap;

use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::Deserialize;
use serde_json::{Value, json};
use smeltd_core::Diagnostics;
use smeltd_engine::connections::check_written;
use smeltd_spec::connection::{DIR, is_connection_name, parse_connection_file};

use crate::error::ApiError;
use crate::files::{Precondition, precondition};
use crate::runs::RunsState;

/// The project file of connection `name`.
fn file_of(name: &str) -> String {
    format!("{DIR}/{name}.yaml")
}

/// `name` when it can name a connection file, else 400 `invalid_name`.
fn checked(name: &str) -> Result<&str, ApiError> {
    if is_connection_name(name) {
        return Ok(name);
    }
    Err(ApiError {
        status: StatusCode::BAD_REQUEST,
        code: "invalid_name",
        message: format!(
            "\"{name}\" can't name a connection. Use letters, digits, \"_\" and \"-\", not starting with \"-\"."
        ),
        issues: None,
    })
}

/// 422 `invalid_connection` listing `ds`, summed up by the first error.
fn invalid(ds: Diagnostics) -> ApiError {
    let first = ds
        .first_error()
        .map_or_else(String::new, |d| d.summary.clone());
    ApiError {
        status: StatusCode::UNPROCESSABLE_ENTITY,
        code: "invalid_connection",
        message: format!("The connection can't be used: {first}"),
        issues: Some(ds),
    }
}

/// The keys of the connection text `bytes` (from `file`), or why they
/// can't be read.
fn keys_of(bytes: &[u8]) -> Result<BTreeMap<String, Value>, Diagnostics> {
    let text = String::from_utf8_lossy(bytes);
    parse_connection_file(&text).map_err(|mut ds| {
        smeltd_spec::source::fill_locations(&text, &mut ds);
        ds
    })
}

/// `GET /connections`: every `connections/<name>.yaml` of the project,
/// by name, with its `type` (when readable) and whether it has no
/// problems.
async fn list(State(st): State<RunsState>) -> Result<Json<Value>, ApiError> {
    let prefix = format!("{DIR}/");
    let mut out = Vec::new();
    for e in st.files.entries().await? {
        let Some(name) = e
            .path
            .strip_prefix(&prefix)
            .and_then(|f| f.strip_suffix(".yaml"))
            .filter(|n| e.kind == "file" && is_connection_name(n))
        else {
            continue;
        };
        let (bytes, _) = st.files.read_tagged(&e.path).await?;
        let (kind, ok) = match keys_of(&bytes) {
            Ok(keys) => (keys.get("type").cloned(), check_written(&keys).is_empty()),
            Err(_) => (None, false),
        };
        out.push(json!({ "name": name, "type": kind, "ok": ok }));
    }
    Ok(Json(json!({ "connections": out })))
}

/// `GET /connections/{name}`: its keys (`null` when the file can't be
/// read), ETag and every problem (empty when it can be saved as is).
async fn read(
    State(st): State<RunsState>,
    Path(name): Path<String>,
) -> Result<Json<Value>, ApiError> {
    let name = checked(&name)?;
    let (bytes, etag) = st.files.read_tagged(&file_of(name)).await?;
    let (keys, problems) = match keys_of(&bytes) {
        Ok(keys) => {
            let problems = check_written(&keys);
            (json!(keys), problems)
        }
        Err(ds) => (Value::Null, ds),
    };
    Ok(Json(json!({
        "name": name,
        "keys": keys,
        "etag": etag,
        "problems": problems,
    })))
}

/// Body of `PUT /connections/{name}`.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Save {
    /// The connection's keys, as its file holds them.
    keys: BTreeMap<String, Value>,
}

/// `PUT /connections/{name}`: checks `keys` (422 with every problem) and
/// saves them; 201 created or 200 replaced, with the new ETag.
async fn save(
    State(st): State<RunsState>,
    Path(name): Path<String>,
    headers: HeaderMap,
    Json(body): Json<Save>,
) -> Result<Response, ApiError> {
    let name = checked(&name)?;
    let problems = check_written(&body.keys);
    if !problems.is_empty() {
        return Err(invalid(problems));
    }
    let text = yaml::to_yaml(&body.keys).map_err(|e| ApiError {
        status: StatusCode::UNPROCESSABLE_ENTITY,
        code: "invalid_connection",
        message: format!("The connection can't be written as YAML: {e}"),
        issues: None,
    })?;
    let pre: Precondition = precondition(&headers);
    let (created, etag) = st.files.put(&file_of(name), text.into_bytes(), pre).await?;
    let status = if created {
        StatusCode::CREATED
    } else {
        StatusCode::OK
    };
    Ok((status, Json(json!({ "name": name, "etag": etag }))).into_response())
}

/// `DELETE /connections/{name}`: 204 once removed (its revisions stay).
async fn remove(
    State(st): State<RunsState>,
    Path(name): Path<String>,
    headers: HeaderMap,
) -> Result<StatusCode, ApiError> {
    let name = checked(&name)?;
    st.files
        .remove(&file_of(name), precondition(&headers))
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

/// Routes mounted under `/api/v1`.
pub fn routes(state: RunsState) -> Router {
    Router::new()
        .route("/connections", get(list))
        .route("/connections/test", post(browse::test))
        .route("/connections/{name}", get(read).put(save).delete(remove))
        .route("/connections/{name}/tables", post(browse::tables))
        .route("/connections/{name}/preview", post(browse::preview))
        .with_state(state)
}
