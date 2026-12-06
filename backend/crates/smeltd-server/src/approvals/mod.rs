//! Production approval workflow API: gates `prod` promotions and `prod`
//! schedules behind Admin review with four-eyes enforcement.
//!
//! Routes under `/api/v1`:
//! - `GET /approvals`: list approval requests (optional `?status=pending|approved|rejected`)
//! - `GET /approvals/{id}`: get one approval request
//! - `POST /approvals/{id}/approve`: approve and atomically execute (Admin only)
//! - `POST /approvals/{id}/reject`: reject without executing (Admin only)

pub mod store;
#[cfg(test)]
mod tests;

use std::sync::Arc;

use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::{Extension, Json};
use serde::{Deserialize, Serialize};
use utoipa::{IntoParams, ToSchema};
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;

use crate::auth::{Caller, Via};
use crate::error::ApiError;
use crate::files::{Files, Precondition};
use crate::promotions::{PromotionStore, map_err as map_promo_err};
pub use store::{
    ALLOW_SELF_APPROVAL_ENV, ApprovalError, ApprovalKind, ApprovalPayload, ApprovalRequest,
    ApprovalStatus, ApprovalStore, REQUIRE_PROD_APPROVAL_ENV,
};

/// Shared state for approval handlers.
#[derive(Clone)]
pub struct ApprovalState {
    /// Approval request persistence and gating config.
    pub store: Arc<ApprovalStore>,
    /// Promotion store used to execute approved `PromoteProd` requests.
    pub promotions: Arc<PromotionStore>,
    /// Project file store used to persist approved `ScheduleProd` requests.
    pub files: Arc<Files>,
}

/// Maps [`ApprovalError`] to an HTTP [`ApiError`].
pub(crate) fn map_err(e: ApprovalError) -> ApiError {
    let (status, code) = match &e {
        ApprovalError::NotFound(_) => (StatusCode::NOT_FOUND, "approval_not_found"),
        ApprovalError::AlreadyDecided(_) => (StatusCode::CONFLICT, "approval_already_decided"),
        ApprovalError::SelfApprovalForbidden(_) => {
            (StatusCode::FORBIDDEN, "self_approval_forbidden")
        }
        ApprovalError::Io(_) => (StatusCode::INTERNAL_SERVER_ERROR, "approval_store"),
    };
    ApiError {
        status,
        code,
        message: e.to_string(),
        issues: None,
    }
}

/// Query filter for `GET /api/v1/approvals`.
#[derive(Debug, Default, Deserialize, IntoParams)]
pub struct ApprovalQuery {
    /// Optional status filter (`pending`, `approved`, `rejected`).
    #[serde(default)]
    pub status: Option<ApprovalStatus>,
}

/// Response body of `GET /api/v1/approvals`.
#[derive(Debug, Serialize, ToSchema)]
pub struct ApprovalList {
    /// Whether production approval gating is enabled.
    pub require_prod_approval: bool,
    /// Matching approval requests, newest first.
    pub approvals: Vec<ApprovalRequest>,
}

/// Request body of `POST /api/v1/approvals/{id}/approve` and `/reject`.
#[derive(Debug, Default, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct DecisionRequest {
    /// Optional reviewer note explaining the decision.
    #[serde(default)]
    pub comment: Option<String>,
}

/// `GET /approvals`: lists approval requests (optionally filtered by status).
#[utoipa::path(get, path = "/approvals", tag = "approvals", operation_id = "list_approvals",
    params(ApprovalQuery),
    responses((status = 200, body = ApprovalList)))]
async fn list(
    State(st): State<ApprovalState>,
    Query(q): Query<ApprovalQuery>,
) -> Result<Json<ApprovalList>, ApiError> {
    let approvals = st.store.list(q.status).map_err(map_err)?;
    Ok(Json(ApprovalList {
        require_prod_approval: st.store.require_prod_approval(),
        approvals,
    }))
}

/// `GET /approvals/{id}`: fetches one approval request.
#[utoipa::path(get, path = "/approvals/{id}", tag = "approvals", operation_id = "get_approval",
    params(("id" = String, Path, description = "Approval request id.")),
    responses((status = 200, body = ApprovalRequest),
        (status = 404, description = "Approval request not found.")))]
async fn get_one(
    State(st): State<ApprovalState>,
    Path(id): Path<String>,
) -> Result<Json<ApprovalRequest>, ApiError> {
    let req = st.store.get(&id).map_err(map_err)?;
    Ok(Json(req))
}

/// `POST /approvals/{id}/approve`: approves a pending request (enforcing
/// four-eyes review) and atomically executes the promotion or schedule save.
#[utoipa::path(post, path = "/approvals/{id}/approve", tag = "approvals", operation_id = "approve_request",
    params(("id" = String, Path, description = "Approval request id.")),
    request_body = DecisionRequest,
    responses((status = 200, body = ApprovalRequest),
        (status = 403, description = "Self-approval forbidden (four-eyes rule)."),
        (status = 404, description = "Approval request not found."),
        (status = 409, description = "Approval request already decided.")))]
async fn approve(
    State(st): State<ApprovalState>,
    Extension(caller): Extension<Caller>,
    Path(id): Path<String>,
    Json(body): Json<DecisionRequest>,
) -> Result<Json<ApprovalRequest>, ApiError> {
    let enforce_four_eyes = caller.via != Via::Open;
    let reviewer = if caller.user.is_empty() {
        "open".to_owned()
    } else {
        caller.user.clone()
    };
    let decided = st
        .store
        .decide(&id, true, &reviewer, enforce_four_eyes, body.comment)
        .map_err(map_err)?;

    match &decided.payload {
        ApprovalPayload::PromoteProd {
            version,
            from_stage,
            to_stage,
            env_overrides,
        } => {
            let promotions = Arc::clone(&st.promotions);
            let version = version.clone();
            let from_stage = *from_stage;
            let to_stage = *to_stage;
            let env_overrides = env_overrides.clone();
            let by = reviewer.clone();
            tokio::task::spawn_blocking(move || {
                promotions.promote(&version, from_stage, to_stage, &by, env_overrides)
            })
            .await
            .map_err(|e| ApiError {
                status: StatusCode::INTERNAL_SERVER_ERROR,
                code: "internal",
                message: format!("Approved promotion task failed: {e}"),
                issues: None,
            })?
            .map_err(map_promo_err)?;
        }
        ApprovalPayload::ScheduleProd { name, yaml } => {
            let rel = format!("schedules/{name}.yaml");
            let pre = if st.files.read_opt(&rel).await?.is_some() {
                Precondition {
                    if_match: Some(headers::IfMatch::any()),
                    if_none_match: None,
                }
            } else {
                Precondition::default()
            };
            st.files.put(&rel, yaml.as_bytes().to_vec(), pre).await?;
        }
    }

    Ok(Json(decided))
}

/// `POST /approvals/{id}/reject`: rejects a pending request without executing it.
#[utoipa::path(post, path = "/approvals/{id}/reject", tag = "approvals", operation_id = "reject_request",
    params(("id" = String, Path, description = "Approval request id.")),
    request_body = DecisionRequest,
    responses((status = 200, body = ApprovalRequest),
        (status = 404, description = "Approval request not found."),
        (status = 409, description = "Approval request already decided.")))]
async fn reject(
    State(st): State<ApprovalState>,
    Extension(caller): Extension<Caller>,
    Path(id): Path<String>,
    Json(body): Json<DecisionRequest>,
) -> Result<Json<ApprovalRequest>, ApiError> {
    let reviewer = if caller.user.is_empty() {
        "open".to_owned()
    } else {
        caller.user
    };
    let decided = st
        .store
        .decide(&id, false, &reviewer, false, body.comment)
        .map_err(map_err)?;
    Ok(Json(decided))
}

/// Approval workflow routes mounted under `/api/v1`.
pub fn routes(state: ApprovalState) -> OpenApiRouter {
    OpenApiRouter::new()
        .routes(routes!(list))
        .routes(routes!(get_one))
        .routes(routes!(approve))
        .routes(routes!(reject))
        .with_state(state)
}
