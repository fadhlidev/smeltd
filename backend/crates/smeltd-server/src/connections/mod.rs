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
mod types;
mod yaml;

use std::collections::BTreeMap;

use axum::Json;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use serde::Deserialize;
use serde_json::Value;
use smeltd_core::Diagnostics;
use smeltd_engine::connections::check_written;
use smeltd_spec::connection::{DIR, parse_connection_file};
use utoipa::ToSchema;
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;

use crate::error::ApiError;
use crate::files::{Precondition, precondition};
use crate::names::yaml_files;
use crate::runs::RunsState;
pub use browse::{ConnectionTest, TableBody, TableList, TestBody, Values};
pub use types::{ColumnEntry, TableEntry};
use types::{Connection, ConnectionList, ConnectionSummary, SavedConnection};

/// The project file of connection `name`.
fn file_of(name: &str) -> String {
    format!("{DIR}/{name}.yaml")
}

/// `name` when it can name a connection file, else 400 `invalid_name`.
fn checked(name: &str) -> Result<&str, ApiError> {
    crate::names::checked("connection", name)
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
#[utoipa::path(get, path = "/connections", tag = "connections", operation_id = "list_connections",
    responses((status = 200, body = ConnectionList)))]
async fn list(State(st): State<RunsState>) -> Result<Json<ConnectionList>, ApiError> {
    let mut out = Vec::new();
    for name in yaml_files(&st.files, DIR).await? {
        let (bytes, _) = st.files.read_tagged(&file_of(&name)).await?;
        let (kind, ok) = match keys_of(&bytes) {
            Ok(keys) => (keys.get("type").cloned(), check_written(&keys).is_empty()),
            Err(_) => (None, false),
        };
        out.push(ConnectionSummary { name, kind, ok });
    }
    Ok(Json(ConnectionList { connections: out }))
}

/// `GET /connections/{name}`: its keys (`null` when the file can't be
/// read), ETag and every problem (empty when it can be saved as is).
#[utoipa::path(get, path = "/connections/{name}", tag = "connections", operation_id = "get_connection",
    params(("name" = String, Path, description = "Connection name.")),
    responses((status = 200, body = Connection)))]
async fn read(
    State(st): State<RunsState>,
    Path(name): Path<String>,
) -> Result<Json<Connection>, ApiError> {
    let name = checked(&name)?;
    let (bytes, etag) = st.files.read_tagged(&file_of(name)).await?;
    let (keys, problems) = match keys_of(&bytes) {
        Ok(keys) => {
            let problems = check_written(&keys);
            (Some(keys), problems)
        }
        Err(ds) => (None, ds),
    };
    Ok(Json(Connection {
        name: name.to_owned(),
        keys,
        etag,
        problems,
    }))
}

/// Body of `PUT /connections/{name}`.
#[derive(Debug, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct SaveConnection {
    /// The connection's keys, as its file holds them.
    #[schema(value_type = Object)]
    keys: BTreeMap<String, Value>,
}

/// `PUT /connections/{name}`: checks `keys` (422 with every problem) and
/// saves them; 201 created or 200 replaced, with the new ETag.
#[utoipa::path(put, path = "/connections/{name}", tag = "connections", operation_id = "save_connection",
    params(("name" = String, Path, description = "Connection name."),
        ("If-Match" = Option<String>, Header, description = "ETag from the last read; needed to replace.")),
    request_body = SaveConnection,
    responses((status = 200, body = SavedConnection, description = "Replaced."),
        (status = 201, body = SavedConnection, description = "Created.")))]
async fn save(
    State(st): State<RunsState>,
    Path(name): Path<String>,
    headers: HeaderMap,
    Json(body): Json<SaveConnection>,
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
    let saved = SavedConnection {
        name: name.to_owned(),
        etag,
    };
    Ok((status, Json(saved)).into_response())
}

/// `DELETE /connections/{name}`: 204 once removed (its revisions stay).
#[utoipa::path(delete, path = "/connections/{name}", tag = "connections", operation_id = "delete_connection",
    params(("name" = String, Path, description = "Connection name."),
        ("If-Match" = Option<String>, Header, description = "ETag from the last read.")),
    responses((status = 204, description = "Deleted.")))]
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
pub fn routes(state: RunsState) -> OpenApiRouter {
    OpenApiRouter::new()
        .routes(routes!(list))
        .routes(routes!(browse::test))
        .routes(routes!(read, save, remove))
        .routes(routes!(browse::tables))
        .routes(routes!(browse::preview))
        .with_state(state)
}
