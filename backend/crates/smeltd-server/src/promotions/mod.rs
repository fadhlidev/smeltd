//! Versioned project releases & stage promotion API (`dev -> staging -> prod`).
//!
//! Routes under `/api/v1`:
//! - `GET /releases`: active stage versions, releases, and promotion history
//! - `POST /releases`: cut a new immutable `dev` release bundle
//! - `POST /promotions`: promote a release `dev -> staging` or `staging -> prod`

pub mod store;
#[cfg(test)]
mod tests;

use std::collections::BTreeMap;
use std::sync::Arc;

use axum::extract::State;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::{Extension, Json};
use serde::Deserialize;
use serde_json::Value;
use utoipa::ToSchema;
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;

use crate::approvals::{ApprovalKind, ApprovalPayload, ApprovalRequest, ApprovalStore};
use crate::auth::Caller;
use crate::error::ApiError;
pub use store::{
    PromotionError, PromotionEvent, PromotionStore, ReleaseOverview, ReleaseRecord, Stage,
    StageState, is_valid_version,
};

/// Maps [`PromotionError`] to an HTTP [`ApiError`].
pub(crate) fn map_err(e: PromotionError) -> ApiError {
    let (status, code) = match &e {
        PromotionError::InvalidVersion(_)
        | PromotionError::InvalidTransition { .. }
        | PromotionError::StageNotReached { .. } => (StatusCode::BAD_REQUEST, "invalid_promotion"),
        PromotionError::AlreadyExists(_) => (StatusCode::CONFLICT, "release_exists"),
        PromotionError::NotFound(_) => (StatusCode::NOT_FOUND, "release_not_found"),
        PromotionError::Integrity(_, _) | PromotionError::Io(_) => {
            (StatusCode::INTERNAL_SERVER_ERROR, "promotion_store")
        }
    };
    ApiError {
        status,
        code,
        message: e.to_string(),
        issues: None,
    }
}

/// Request body of `POST /api/v1/releases`.
#[derive(Debug, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct CreateReleaseRequest {
    /// Release version label (e.g. `"1.0.0"`).
    pub version: String,
    /// Optional release notes.
    #[serde(default)]
    pub notes: String,
    /// Optional per-stage environment variable overrides.
    #[serde(default)]
    pub env_overrides: BTreeMap<String, BTreeMap<String, Value>>,
}

/// Request body of `POST /api/v1/promotions`.
#[derive(Debug, Clone, Deserialize, serde::Serialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct PromoteRequest {
    /// Release version to promote.
    pub version: String,
    /// Source stage (`dev` or `staging`).
    pub from_stage: Stage,
    /// Target stage (`staging` or `prod`).
    pub to_stage: Stage,
    /// Additional environment overrides merged into `env/<to_stage>.yaml`.
    #[serde(default)]
    pub env_overrides: BTreeMap<String, Value>,
}

/// `GET /releases`: lists releases, active versions per stage, and promotion history.
#[utoipa::path(get, path = "/releases", tag = "promotions", operation_id = "list_releases",
    responses((status = 200, body = ReleaseOverview)))]
async fn list_releases(
    State(store): State<Arc<PromotionStore>>,
) -> Result<Json<ReleaseOverview>, ApiError> {
    let overview = store.list().map_err(map_err)?;
    Ok(Json(overview))
}

/// `POST /releases`: cuts a new immutable versioned release bundle in `dev`.
#[utoipa::path(post, path = "/releases", tag = "promotions", operation_id = "create_release",
    request_body = CreateReleaseRequest,
    responses((status = 201, body = ReleaseRecord),
        (status = 400, description = "Invalid version label."),
        (status = 409, description = "Release version already exists.")))]
async fn create_release(
    State(store): State<Arc<PromotionStore>>,
    Extension(caller): Extension<Caller>,
    Json(body): Json<CreateReleaseRequest>,
) -> Result<(StatusCode, Json<ReleaseRecord>), ApiError> {
    let actor = if caller.user.is_empty() {
        "open".to_owned()
    } else {
        caller.user
    };
    let rec = tokio::task::spawn_blocking(move || {
        store.cut_release(&body.version, &actor, body.notes, body.env_overrides)
    })
    .await
    .map_err(|e| ApiError {
        status: StatusCode::INTERNAL_SERVER_ERROR,
        code: "internal",
        message: format!("Release creation task failed: {e}"),
        issues: None,
    })?
    .map_err(map_err)?;
    Ok((StatusCode::CREATED, Json(rec)))
}

/// `POST /promotions`: promotes a release `dev -> staging` or `staging -> prod`.
/// When `to_stage == prod` and production approval is enabled, returns `202 Accepted`
/// with a pending [`ApprovalRequest`] instead of promoting immediately.
#[utoipa::path(post, path = "/promotions", tag = "promotions", operation_id = "promote_release",
    request_body = PromoteRequest,
    responses((status = 200, body = PromotionEvent, description = "Promoted immediately."),
        (status = 202, body = ApprovalRequest, description = "Queued for production approval."),
        (status = 400, description = "Invalid stage transition or prerequisite stage not reached."),
        (status = 404, description = "Release version not found.")))]
async fn promote(
    State(store): State<Arc<PromotionStore>>,
    Extension(caller): Extension<Caller>,
    Extension(approvals): Extension<Arc<ApprovalStore>>,
    Json(body): Json<PromoteRequest>,
) -> Result<Response, ApiError> {
    let actor = if caller.user.is_empty() {
        "open".to_owned()
    } else {
        caller.user
    };
    if body.to_stage == Stage::Prod && approvals.require_prod_approval() {
        store
            .validate_promotion(&body.version, body.from_stage, body.to_stage)
            .map_err(map_err)?;
        let summary = format!(
            "Promote release {} ({} -> prod)",
            body.version,
            body.from_stage.as_str()
        );
        let req = approvals
            .submit(
                ApprovalKind::PromoteProd,
                summary,
                actor,
                ApprovalPayload::PromoteProd {
                    version: body.version,
                    from_stage: body.from_stage,
                    to_stage: body.to_stage,
                    env_overrides: body.env_overrides,
                },
            )
            .map_err(crate::approvals::map_err)?;
        return Ok((StatusCode::ACCEPTED, Json(req)).into_response());
    }
    let event = tokio::task::spawn_blocking(move || {
        store.promote(
            &body.version,
            body.from_stage,
            body.to_stage,
            &actor,
            body.env_overrides,
        )
    })
    .await
    .map_err(|e| ApiError {
        status: StatusCode::INTERNAL_SERVER_ERROR,
        code: "internal",
        message: format!("Promotion task failed: {e}"),
        issues: None,
    })?
    .map_err(map_err)?;
    Ok((StatusCode::OK, Json(event)).into_response())
}

/// Promotion & release routes mounted under `/api/v1`.
pub fn routes(store: Arc<PromotionStore>) -> OpenApiRouter {
    OpenApiRouter::new()
        .routes(routes!(list_releases, create_release))
        .routes(routes!(promote))
        .with_state(store)
}
