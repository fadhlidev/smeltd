//! Plugin Registry and Manager HTTP API (`/api/v1/plugins/*`).

pub mod store;
#[cfg(test)]
mod tests;

use std::sync::Arc;

use axum::Json;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;

use crate::error::ApiError;
pub use store::{
    CatalogPlugin, InstallPluginRequest, InstalledPlugin, PluginError, PluginStore,
    TogglePluginRequest,
};

/// Maps [`PluginError`] into an HTTP [`ApiError`].
fn map_err(err: PluginError) -> ApiError {
    match err {
        PluginError::Invalid(msg) => ApiError {
            status: StatusCode::BAD_REQUEST,
            code: "invalid_plugin",
            message: msg,
            issues: None,
        },
        PluginError::NotFound(id) => ApiError {
            status: StatusCode::NOT_FOUND,
            code: "plugin_not_found",
            message: format!("Plugin `{id}` not found."),
            issues: None,
        },
        PluginError::Io(msg) => ApiError {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            code: "plugin_store_error",
            message: msg,
            issues: None,
        },
    }
}

/// Returns the `/plugins` routes for mounting under `/api/v1`.
pub fn routes(store: Arc<PluginStore>) -> OpenApiRouter {
    OpenApiRouter::new()
        .routes(routes!(list_plugins))
        .routes(routes!(install_plugin))
        .routes(routes!(plugin_catalog))
        .routes(routes!(toggle_plugin, uninstall_plugin))
        .with_state(store)
}

/// `GET /api/v1/plugins` — lists all installed WASM plugins.
#[utoipa::path(
    get,
    path = "/plugins",
    tag = "plugins",
    responses(
        (status = 200, description = "Installed plugins", body = Vec<InstalledPlugin>),
    )
)]
async fn list_plugins(
    State(store): State<Arc<PluginStore>>,
) -> Result<Json<Vec<InstalledPlugin>>, ApiError> {
    store.list().map(Json).map_err(map_err)
}

/// `POST /api/v1/plugins/install` — validates and installs or upgrades a WASM plugin.
#[utoipa::path(
    post,
    path = "/plugins/install",
    tag = "plugins",
    request_body = InstallPluginRequest,
    responses(
        (status = 201, description = "Plugin installed", body = InstalledPlugin),
        (status = 400, description = "Invalid plugin manifest or WASM binary", body = crate::error::ErrorBody),
    )
)]
async fn install_plugin(
    State(store): State<Arc<PluginStore>>,
    Json(req): Json<InstallPluginRequest>,
) -> Result<(StatusCode, Json<InstalledPlugin>), ApiError> {
    let installed = store.install(req).map_err(map_err)?;
    Ok((StatusCode::CREATED, Json(installed)))
}

/// `PATCH /api/v1/plugins/{id}` — enables or disables an installed plugin.
#[utoipa::path(
    patch,
    path = "/plugins/{id}",
    tag = "plugins",
    params(("id" = String, Path, description = "Plugin ID")),
    request_body = TogglePluginRequest,
    responses(
        (status = 200, description = "Plugin updated", body = InstalledPlugin),
        (status = 404, description = "Plugin not found", body = crate::error::ErrorBody),
    )
)]
async fn toggle_plugin(
    State(store): State<Arc<PluginStore>>,
    Path(id): Path<String>,
    Json(req): Json<TogglePluginRequest>,
) -> Result<Json<InstalledPlugin>, ApiError> {
    store
        .set_enabled(&id, req.enabled)
        .map(Json)
        .map_err(map_err)
}

/// `DELETE /api/v1/plugins/{id}` — uninstalls a plugin and removes its binary.
#[utoipa::path(
    delete,
    path = "/plugins/{id}",
    tag = "plugins",
    params(("id" = String, Path, description = "Plugin ID")),
    responses(
        (status = 204, description = "Plugin uninstalled"),
        (status = 404, description = "Plugin not found", body = crate::error::ErrorBody),
    )
)]
async fn uninstall_plugin(
    State(store): State<Arc<PluginStore>>,
    Path(id): Path<String>,
) -> Result<StatusCode, ApiError> {
    store.uninstall(&id).map_err(map_err)?;
    Ok(StatusCode::NO_CONTENT)
}

/// `GET /api/v1/plugins/catalog` — lists plugins available in the registry catalog.
#[utoipa::path(
    get,
    path = "/plugins/catalog",
    tag = "plugins",
    responses(
        (status = 200, description = "Available registry plugins", body = Vec<CatalogPlugin>),
    )
)]
async fn plugin_catalog(State(store): State<Arc<PluginStore>>) -> Json<Vec<CatalogPlugin>> {
    Json(store.catalog())
}
