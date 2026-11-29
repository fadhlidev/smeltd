//! Storage API: names of the project's `storages/<name>.yaml` files, the
//! logins file nodes and tasks use for remote files (`storage: <name>`).
//!
//! Routes under `/api/v1`:
//! - `GET /storages`: names of every storage
//!
//! The files themselves are edited like any project file (`PUT /files`);
//! their keys hold `${secret:NAME}` references, never secret values.

#[cfg(test)]
mod tests;

use std::sync::Arc;

use axum::Json;
use axum::extract::State;
use serde::Serialize;
use smeltd_spec::storage::DIR;
use utoipa::ToSchema;
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;

use crate::error::ApiError;
use crate::files::Files;
use crate::names::yaml_files;

/// Answer of `GET /storages`.
#[derive(Debug, Serialize, ToSchema)]
pub struct StorageList {
    /// Storage names, sorted.
    pub storages: Vec<String>,
}

/// `GET /storages`: names of the storages, sorted.
#[utoipa::path(get, path = "/storages", tag = "storages", operation_id = "list_storages",
    responses((status = 200, body = StorageList)))]
async fn list(State(files): State<Arc<Files>>) -> Result<Json<StorageList>, ApiError> {
    let storages = yaml_files(&files, DIR).await?;
    Ok(Json(StorageList { storages }))
}

/// Routes of the storage API.
pub fn routes(files: Arc<Files>) -> OpenApiRouter {
    OpenApiRouter::new().routes(routes!(list)).with_state(files)
}
