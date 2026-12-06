//! Alerting rules API (`/api/v1/alerts/...`): CRUD for duration, zero-records,
//! error-rate, and failure alert rules plus triggered alert event history.
//!
//! Routes under `/api/v1`:
//! - `GET /alerts`: list configured alert rules
//! - `POST /alerts`: create an alert rule
//! - `PUT /alerts/{id}`: update an alert rule
//! - `DELETE /alerts/{id}`: delete an alert rule
//! - `GET /alerts/events`: list recent triggered alert events

pub mod store;
#[cfg(test)]
mod tests;

use std::sync::Arc;

use axum::Json;
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use serde::{Deserialize, Serialize};
use utoipa::{IntoParams, ToSchema};
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;

use crate::error::ApiError;
pub use store::{AlertCondition, AlertError, AlertEvent, AlertRule, AlertStore, UpsertAlertRule};

/// Maps [`AlertError`] to an HTTP [`ApiError`].
fn map_err(e: AlertError) -> ApiError {
    let (status, code) = match &e {
        AlertError::Invalid(_) => (StatusCode::BAD_REQUEST, "invalid_alert_rule"),
        AlertError::NotFound(_) => (StatusCode::NOT_FOUND, "alert_rule_not_found"),
        AlertError::Io(_) => (StatusCode::INTERNAL_SERVER_ERROR, "alert_store"),
    };
    ApiError {
        status,
        code,
        message: e.to_string(),
        issues: None,
    }
}

/// Answer of `GET /api/v1/alerts`.
#[derive(Debug, Serialize, ToSchema)]
pub struct AlertRuleList {
    /// Configured alerting rules.
    pub rules: Vec<AlertRule>,
}

/// Query parameters for `GET /api/v1/alerts/events`.
#[derive(Debug, Default, Deserialize, IntoParams)]
pub struct AlertEventsQuery {
    /// Maximum number of recent events to return (default 50).
    #[serde(default)]
    pub limit: Option<usize>,
}

/// Answer of `GET /api/v1/alerts/events`.
#[derive(Debug, Serialize, ToSchema)]
pub struct AlertEventList {
    /// Recent triggered alert events, newest first.
    pub events: Vec<AlertEvent>,
}

/// `GET /alerts`: lists all configured alerting rules.
#[utoipa::path(get, path = "/alerts", tag = "alerts", operation_id = "list_alert_rules",
    responses((status = 200, body = AlertRuleList)))]
async fn list_rules(State(store): State<Arc<AlertStore>>) -> Result<Json<AlertRuleList>, ApiError> {
    let rules = store.list_rules().map_err(map_err)?;
    Ok(Json(AlertRuleList { rules }))
}

/// `POST /alerts`: creates a new alerting rule.
#[utoipa::path(post, path = "/alerts", tag = "alerts", operation_id = "create_alert_rule",
    request_body = UpsertAlertRule,
    responses((status = 201, body = AlertRule),
        (status = 400, description = "Invalid rule definition.")))]
async fn create_rule(
    State(store): State<Arc<AlertStore>>,
    Json(body): Json<UpsertAlertRule>,
) -> Result<(StatusCode, Json<AlertRule>), ApiError> {
    let rule = store.create_rule(body).map_err(map_err)?;
    Ok((StatusCode::CREATED, Json(rule)))
}

/// `PUT /alerts/{id}`: replaces an existing alerting rule.
#[utoipa::path(put, path = "/alerts/{id}", tag = "alerts", operation_id = "update_alert_rule",
    params(("id" = String, Path, description = "Alert rule id.")),
    request_body = UpsertAlertRule,
    responses((status = 200, body = AlertRule),
        (status = 400, description = "Invalid rule definition."),
        (status = 404, description = "Alert rule not found.")))]
async fn update_rule(
    State(store): State<Arc<AlertStore>>,
    Path(id): Path<String>,
    Json(body): Json<UpsertAlertRule>,
) -> Result<Json<AlertRule>, ApiError> {
    let rule = store.update_rule(&id, body).map_err(map_err)?;
    Ok(Json(rule))
}

/// `DELETE /alerts/{id}`: deletes an alerting rule.
#[utoipa::path(delete, path = "/alerts/{id}", tag = "alerts", operation_id = "delete_alert_rule",
    params(("id" = String, Path, description = "Alert rule id.")),
    responses((status = 204, description = "Alert rule deleted."),
        (status = 404, description = "Alert rule not found.")))]
async fn delete_rule(
    State(store): State<Arc<AlertStore>>,
    Path(id): Path<String>,
) -> Result<StatusCode, ApiError> {
    store.delete_rule(&id).map_err(map_err)?;
    Ok(StatusCode::NO_CONTENT)
}

/// `GET /alerts/events`: lists recent triggered alert events.
#[utoipa::path(get, path = "/alerts/events", tag = "alerts", operation_id = "list_alert_events",
    params(AlertEventsQuery),
    responses((status = 200, body = AlertEventList)))]
async fn list_events(
    State(store): State<Arc<AlertStore>>,
    Query(q): Query<AlertEventsQuery>,
) -> Result<Json<AlertEventList>, ApiError> {
    let events = store.list_events(q.limit.unwrap_or(50)).map_err(map_err)?;
    Ok(Json(AlertEventList { events }))
}

/// Alerting routes mounted under `/api/v1`.
pub fn routes(store: Arc<AlertStore>) -> OpenApiRouter {
    OpenApiRouter::new()
        .routes(routes!(list_rules, create_rule))
        .routes(routes!(list_events))
        .routes(routes!(update_rule, delete_rule))
        .with_state(store)
}
