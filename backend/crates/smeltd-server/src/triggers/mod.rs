//! Webhook, REST, and Event Triggers API (`/api/v1/triggers/*`).

pub mod events;
pub mod store;
#[cfg(test)]
mod tests;

use std::collections::BTreeMap;
use std::sync::Arc;

use axum::Json;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use smeltd_engine::secrets::StoreLocation;
use utoipa::ToSchema;
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;

use crate::error::ApiError;
use crate::files::Files;
use crate::project::Project;
use crate::runs::{RunRequest, Runs, prepare_run};

pub use events::{poll_kafka_messages, poll_s3_landing};
pub use store::{
    KafkaTriggerConfig, S3TriggerConfig, TriggerError, TriggerKind, TriggerRule, TriggerStore,
    hmac_sha256_hex, verify_hmac_sha256,
};

/// Shared state for `/api/v1/triggers/*` routes.
#[derive(Clone)]
pub struct TriggerState {
    /// Persistent trigger store.
    pub store: Arc<TriggerStore>,
    /// Run registry to start triggered pipelines/workflows.
    pub runs: Arc<Runs>,
    /// Project directory handle.
    pub project: Arc<Project>,
    /// Project file store.
    pub files: Arc<Files>,
    /// Secret store location for preparing triggered runs.
    pub secrets: StoreLocation,
}

/// Response body returned by `POST /api/v1/triggers/{id}` (`202 Accepted`).
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct TriggerFired {
    /// ID of the trigger that fired.
    pub trigger_id: String,
    /// ID of the started run.
    pub run_id: String,
    /// Initial run status (`"queued"` or `"running"`).
    pub status: String,
}

/// Maps [`TriggerError`] to [`ApiError`].
fn map_err(err: TriggerError) -> ApiError {
    match err {
        TriggerError::Invalid(msg) => ApiError {
            status: StatusCode::BAD_REQUEST,
            code: "invalid_trigger",
            message: msg,
            issues: None,
        },
        TriggerError::NotFound(id) => ApiError {
            status: StatusCode::NOT_FOUND,
            code: "trigger_not_found",
            message: format!("Trigger `{id}` not found."),
            issues: None,
        },
        TriggerError::Io(msg) => ApiError {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            code: "trigger_store_error",
            message: msg,
            issues: None,
        },
    }
}

/// Returns the `/triggers` routes for mounting under `/api/v1`.
pub fn routes(state: TriggerState) -> OpenApiRouter {
    OpenApiRouter::new()
        .routes(routes!(list_triggers, upsert_trigger))
        .routes(routes!(fire_trigger, delete_trigger))
        .with_state(state)
}

/// `GET /api/v1/triggers` — lists all configured webhook, REST, and event triggers.
#[utoipa::path(
    get,
    path = "/triggers",
    tag = "triggers",
    responses(
        (status = 200, description = "Configured triggers", body = Vec<TriggerRule>),
    )
)]
async fn list_triggers(State(st): State<TriggerState>) -> Result<Json<Vec<TriggerRule>>, ApiError> {
    st.store.list().map(Json).map_err(map_err)
}

/// `POST /api/v1/triggers` — creates or updates a trigger rule.
#[utoipa::path(
    post,
    path = "/triggers",
    tag = "triggers",
    request_body = TriggerRule,
    responses(
        (status = 201, description = "Trigger saved", body = TriggerRule),
        (status = 400, description = "Invalid trigger rule", body = crate::error::ErrorBody),
    )
)]
async fn upsert_trigger(
    State(st): State<TriggerState>,
    Json(rule): Json<TriggerRule>,
) -> Result<(StatusCode, Json<TriggerRule>), ApiError> {
    let saved = st.store.upsert(rule).map_err(map_err)?;
    Ok((StatusCode::CREATED, Json(saved)))
}

/// `DELETE /api/v1/triggers/{id}` — deletes a trigger rule.
#[utoipa::path(
    delete,
    path = "/triggers/{id}",
    tag = "triggers",
    params(("id" = String, Path, description = "Trigger ID")),
    responses(
        (status = 204, description = "Trigger deleted"),
        (status = 404, description = "Trigger not found", body = crate::error::ErrorBody),
    )
)]
async fn delete_trigger(
    State(st): State<TriggerState>,
    Path(id): Path<String>,
) -> Result<StatusCode, ApiError> {
    st.store.delete(&id).map_err(map_err)?;
    Ok(StatusCode::NO_CONTENT)
}

/// `POST /api/v1/triggers/{id}` — fires a webhook or REST trigger, verifies
/// optional `X-Smeltd-Signature` HMAC-SHA256, and starts the target run (`202`).
#[utoipa::path(
    post,
    path = "/triggers/{id}",
    tag = "triggers",
    params(("id" = String, Path, description = "Trigger ID")),
    responses(
        (status = 202, description = "Triggered run started", body = TriggerFired),
        (status = 401, description = "Invalid or missing webhook signature", body = crate::error::ErrorBody),
        (status = 404, description = "Trigger not found", body = crate::error::ErrorBody),
        (status = 409, description = "Trigger is disabled", body = crate::error::ErrorBody),
    )
)]
async fn fire_trigger(
    State(st): State<TriggerState>,
    Path(id): Path<String>,
    headers: HeaderMap,
    body: String,
) -> Result<(StatusCode, Json<TriggerFired>), ApiError> {
    let rule = st.store.get(&id).map_err(map_err)?;
    if !rule.enabled {
        return Err(ApiError {
            status: StatusCode::CONFLICT,
            code: "trigger_disabled",
            message: format!("Trigger `{id}` is disabled."),
            issues: None,
        });
    }

    if let Some(secret) = &rule.secret {
        let sig = headers
            .get("x-smeltd-signature")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        if !verify_hmac_sha256(secret, body.as_bytes(), sig) {
            return Err(ApiError {
                status: StatusCode::UNAUTHORIZED,
                code: "invalid_signature",
                message: "Missing or invalid X-Smeltd-Signature header.".to_string(),
                issues: None,
            });
        }
    }

    let mut params = rule.default_params.clone();
    if !body.is_empty()
        && let Ok(Value::Object(map)) = serde_json::from_str::<Value>(&body)
    {
        for (k, v) in map {
            params.insert(k, v);
        }
    }

    let fired = start_triggered_run(&st, &rule, params).await?;
    Ok((StatusCode::ACCEPTED, Json(fired)))
}

/// Prepares and starts a run for `rule` with merged `params`.
pub async fn start_triggered_run(
    st: &TriggerState,
    rule: &TriggerRule,
    params: BTreeMap<String, Value>,
) -> Result<TriggerFired, ApiError> {
    let req = RunRequest {
        path: Some(rule.definition_path.clone()),
        definition: None,
        params,
        env: rule.env.clone(),
        timeout: None,
        breakpoints: Vec::new(),
        labels: Vec::new(),
    };
    let prepared = prepare_run(&req, &st.files, &st.secrets, &st.project.dir).await?;
    let started = st.runs.start(prepared).map_err(|q| ApiError {
        status: StatusCode::TOO_MANY_REQUESTS,
        code: "queue_full",
        message: format!("Run queue is full ({} waiting).", q.waiting),
        issues: None,
    })?;
    Ok(TriggerFired {
        trigger_id: rule.id.clone(),
        run_id: started.run_id,
        status: started.status.to_string(),
    })
}
