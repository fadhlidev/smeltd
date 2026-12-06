//! Audit log feature: records who changed or ran what and when, with
//! Admin-only query and JSONL/CSV export endpoints.
//!
//! Routes under `/api/v1`:
//! - `GET /audit`: paginated, filterable audit event list (Admin only)
//! - `GET /audit/export?format=jsonl|csv`: downloadable export (Admin only)

pub mod middleware;
pub mod store;
#[cfg(test)]
mod tests;

use std::sync::Arc;

use axum::Json;
use axum::extract::{Query, State};
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use serde::Deserialize;
use utoipa::IntoParams;
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;

use crate::error::ApiError;
pub use middleware::middleware;
pub use store::{AuditEvent, AuditFilter, AuditLog, AuditOutcome, AuditPage};

/// Export format query parameter for `GET /api/v1/audit/export`.
#[derive(Debug, Default, Deserialize, IntoParams)]
pub struct ExportQuery {
    /// Output format: `"jsonl"` (default) or `"csv"`.
    #[serde(default)]
    pub format: Option<String>,
    /// Filter by exact actor name.
    #[serde(default)]
    pub actor: Option<String>,
    /// Filter by action prefix.
    #[serde(default)]
    pub action: Option<String>,
    /// Filter by resource substring.
    #[serde(default)]
    pub resource: Option<String>,
    /// Filter by exact tenant ID.
    #[serde(default)]
    pub tenant: Option<String>,
    /// Inclusive lower bound timestamp (RFC 3339).
    #[serde(default)]
    pub from: Option<String>,
    /// Inclusive upper bound timestamp (RFC 3339).
    #[serde(default)]
    pub to: Option<String>,
}

/// 500 `audit_store`: reading the audit log failed.
fn store_err(e: &std::io::Error) -> ApiError {
    ApiError {
        status: StatusCode::INTERNAL_SERVER_ERROR,
        code: "audit_store",
        message: format!("Could not read the audit log: {e}"),
        issues: None,
    }
}

/// `GET /audit`: returns matching audit events (newest first).
#[utoipa::path(get, path = "/audit", tag = "audit", operation_id = "list_audit_events",
    params(AuditFilter),
    responses((status = 200, body = AuditPage)))]
async fn list(
    State(log): State<Arc<AuditLog>>,
    Query(filter): Query<AuditFilter>,
) -> Result<Json<AuditPage>, ApiError> {
    let page = tokio::task::spawn_blocking(move || log.query(&filter))
        .await
        .map_err(|e| ApiError {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            code: "internal",
            message: format!("Audit query task failed: {e}"),
            issues: None,
        })?
        .map_err(|e| store_err(&e))?;
    Ok(Json(page))
}

/// `GET /audit/export`: downloads matching audit events as JSONL or CSV.
#[utoipa::path(get, path = "/audit/export", tag = "audit", operation_id = "export_audit_events",
    params(ExportQuery),
    responses((status = 200, description = "Audit log export (JSONL or CSV)", content_type = "text/plain")))]
async fn export(
    State(log): State<Arc<AuditLog>>,
    Query(q): Query<ExportQuery>,
) -> Result<Response, ApiError> {
    let fmt = q
        .format
        .as_deref()
        .unwrap_or("jsonl")
        .trim()
        .to_ascii_lowercase();
    let filter = AuditFilter {
        actor: q.actor,
        action: q.action,
        resource: q.resource,
        tenant: q.tenant,
        from: q.from,
        to: q.to,
        limit: None,
        offset: None,
    };
    match fmt.as_str() {
        "jsonl" | "ndjson" => {
            let body = tokio::task::spawn_blocking(move || log.export_jsonl(&filter))
                .await
                .map_err(|e| ApiError {
                    status: StatusCode::INTERNAL_SERVER_ERROR,
                    code: "internal",
                    message: format!("Audit export task failed: {e}"),
                    issues: None,
                })?
                .map_err(|e| store_err(&e))?;
            Ok((
                [
                    (header::CONTENT_TYPE, "application/x-ndjson; charset=utf-8"),
                    (
                        header::CONTENT_DISPOSITION,
                        "attachment; filename=\"smeltd-audit.jsonl\"",
                    ),
                ],
                body,
            )
                .into_response())
        }
        "csv" => {
            let body = tokio::task::spawn_blocking(move || log.export_csv(&filter))
                .await
                .map_err(|e| ApiError {
                    status: StatusCode::INTERNAL_SERVER_ERROR,
                    code: "internal",
                    message: format!("Audit export task failed: {e}"),
                    issues: None,
                })?
                .map_err(|e| store_err(&e))?;
            Ok((
                [
                    (header::CONTENT_TYPE, "text/csv; charset=utf-8"),
                    (
                        header::CONTENT_DISPOSITION,
                        "attachment; filename=\"smeltd-audit.csv\"",
                    ),
                ],
                body,
            )
                .into_response())
        }
        other => Err(ApiError {
            status: StatusCode::BAD_REQUEST,
            code: "invalid_format",
            message: format!("Unknown audit export format \"{other}\". Use \"jsonl\" or \"csv\"."),
            issues: None,
        }),
    }
}

/// Audit log routes under `/api/v1`.
pub fn routes(log: Arc<AuditLog>) -> OpenApiRouter {
    OpenApiRouter::new()
        .routes(routes!(list))
        .routes(routes!(export))
        .with_state(log)
}
