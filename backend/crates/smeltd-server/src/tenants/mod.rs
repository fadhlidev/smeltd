//! Multi-tenant workspace feature: Admin CRUD for isolated workspaces under
//! `SMELTD_TENANTS_DIR`.
//!
//! Routes under `/api/v1`:
//! - `GET /tenants`: list provisioned tenant workspaces (Admin only)
//! - `POST /tenants`: create a new isolated tenant workspace (Admin only)
//! - `GET /tenants/{id}`: get metadata for one tenant (Admin only)
//! - `DELETE /tenants/{id}`: remove a tenant workspace (Admin only)

pub mod store;
#[cfg(test)]
mod tests;

use std::sync::Arc;

use axum::Json;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;

use crate::error::ApiError;
pub use store::{
    DEFAULT_TENANT, TENANT_HEADER, TENANTS_DIR_ENV, TenantError, TenantInfo, TenantManager,
    TenantWorkspace, is_tenant_id,
};

/// Maps [`TenantError`] to an HTTP [`ApiError`].
fn map_err(e: TenantError) -> ApiError {
    let (status, code) = match &e {
        TenantError::InvalidId(_) => (StatusCode::BAD_REQUEST, "invalid_tenant_id"),
        TenantError::AlreadyExists(_) => (StatusCode::CONFLICT, "tenant_exists"),
        TenantError::NotFound(_) => (StatusCode::NOT_FOUND, "tenant_not_found"),
        TenantError::CannotDeleteDefault => (StatusCode::CONFLICT, "cannot_delete_default"),
        TenantError::Disabled => (StatusCode::CONFLICT, "multi_tenant_disabled"),
        TenantError::Io(_) => (StatusCode::INTERNAL_SERVER_ERROR, "tenant_store"),
    };
    ApiError {
        status,
        code,
        message: e.to_string(),
        issues: None,
    }
}

/// Answer of `GET /tenants`.
#[derive(Debug, Serialize, ToSchema)]
pub struct TenantList {
    /// Whether multi-tenant mode (`SMELTD_TENANTS_DIR`) is enabled.
    pub enabled: bool,
    /// Provisioned tenant workspaces, sorted by ID.
    pub tenants: Vec<TenantInfo>,
}

/// Request body of `POST /tenants`.
#[derive(Debug, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct CreateTenant {
    /// Unique tenant ID (`[a-z0-9][a-z0-9_-]*`).
    pub id: String,
    /// Optional human-readable workspace display name.
    #[serde(default)]
    pub display_name: String,
}

/// `GET /tenants`: lists provisioned tenant workspaces.
#[utoipa::path(get, path = "/tenants", tag = "tenants", operation_id = "list_tenants",
    responses((status = 200, body = TenantList)))]
async fn list(State(mgr): State<Arc<TenantManager>>) -> Result<Json<TenantList>, ApiError> {
    let enabled = mgr.enabled();
    let tenants = mgr.list().map_err(map_err)?;
    Ok(Json(TenantList { enabled, tenants }))
}

/// `POST /tenants`: creates a new isolated tenant workspace.
#[utoipa::path(post, path = "/tenants", tag = "tenants", operation_id = "create_tenant",
    request_body = CreateTenant,
    responses((status = 201, body = TenantInfo),
        (status = 400, description = "Invalid tenant id."),
        (status = 409, description = "Tenant already exists or multi-tenant mode is disabled.")))]
async fn create(
    State(mgr): State<Arc<TenantManager>>,
    Json(body): Json<CreateTenant>,
) -> Result<(StatusCode, Json<TenantInfo>), ApiError> {
    let info = mgr.create(&body.id, &body.display_name).map_err(map_err)?;
    Ok((StatusCode::CREATED, Json(info)))
}

/// `GET /tenants/{id}`: fetches metadata for one tenant workspace.
#[utoipa::path(get, path = "/tenants/{id}", tag = "tenants", operation_id = "get_tenant",
    params(("id" = String, Path, description = "Tenant workspace id.")),
    responses((status = 200, body = TenantInfo),
        (status = 404, description = "Tenant not found.")))]
async fn get_one(
    State(mgr): State<Arc<TenantManager>>,
    Path(id): Path<String>,
) -> Result<Json<TenantInfo>, ApiError> {
    let info = mgr.get_info(&id).map_err(map_err)?;
    Ok(Json(info))
}

/// `DELETE /tenants/{id}`: deletes a tenant workspace (except `default`).
#[utoipa::path(delete, path = "/tenants/{id}", tag = "tenants", operation_id = "delete_tenant",
    params(("id" = String, Path, description = "Tenant workspace id.")),
    responses((status = 204, description = "Tenant deleted."),
        (status = 404, description = "Tenant not found."),
        (status = 409, description = "Cannot delete default tenant.")))]
async fn delete_one(
    State(mgr): State<Arc<TenantManager>>,
    Path(id): Path<String>,
) -> Result<StatusCode, ApiError> {
    mgr.delete(&id).map_err(map_err)?;
    Ok(StatusCode::NO_CONTENT)
}

/// Tenant management routes mounted under `/api/v1`.
pub fn routes(mgr: Arc<TenantManager>) -> OpenApiRouter {
    OpenApiRouter::new()
        .routes(routes!(list, create))
        .routes(routes!(get_one, delete_one))
        .with_state(mgr)
}
