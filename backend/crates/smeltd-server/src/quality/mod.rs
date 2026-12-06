//! Data profiling and reusable data quality rules API (`/api/v1/quality/*`).

pub mod profile;
pub mod rules;
#[cfg(test)]
mod tests;

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::RecordBatch;
use axum::Json;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use serde_json::Value;
use smeltd_engine::Registry;
use smeltd_engine::preview::{PreviewRequest, preview};
use smeltd_engine::secrets::StoreLocation;
use smeltd_spec::Definition;
use tokio_util::sync::CancellationToken;
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;

use crate::error::ApiError;
use crate::files::Files;
use crate::project::Project;
use crate::runs::{RunRequest, run_context};

pub use profile::{ColumnProfile, ProfileReport, ProfileRequest, TopValue, profile_batches};
pub use rules::{
    EvaluateQualityRequest, QualityError, QualityReport, QualityRule, QualityRuleKind,
    QualityStore, RuleResult, evaluate_rules,
};

/// Default rows sampled for profiling and quality evaluation.
const DEFAULT_SAMPLE_LIMIT: usize = 10_000;
/// Hard ceiling on rows sampled per request.
const MAX_SAMPLE_LIMIT: usize = 50_000;

/// Shared state for `/api/v1/quality/*` routes.
#[derive(Clone)]
pub struct QualityState {
    /// Persistent rules & evaluation report store.
    pub store: Arc<QualityStore>,
    /// Project folder handle.
    pub project: Arc<Project>,
    /// Project file store.
    pub files: Arc<Files>,
    /// Secret store location.
    pub secrets: StoreLocation,
}

/// Maps [`QualityError`] to [`ApiError`].
fn map_err(err: QualityError) -> ApiError {
    match err {
        QualityError::Invalid(msg) => ApiError {
            status: StatusCode::BAD_REQUEST,
            code: "invalid_quality_rule",
            message: msg,
            issues: None,
        },
        QualityError::NotFound(id) => ApiError {
            status: StatusCode::NOT_FOUND,
            code: "quality_rule_not_found",
            message: format!("Quality rule `{id}` not found."),
            issues: None,
        },
        QualityError::Io(msg) => ApiError {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            code: "quality_store_error",
            message: msg,
            issues: None,
        },
    }
}

/// Returns the `/quality` routes for mounting under `/api/v1`.
pub fn routes(state: QualityState) -> OpenApiRouter {
    OpenApiRouter::new()
        .routes(routes!(profile_pipeline))
        .routes(routes!(list_rules, upsert_rule))
        .routes(routes!(delete_rule))
        .routes(routes!(evaluate_quality))
        .routes(routes!(list_reports))
        .with_state(state)
}

/// `POST /api/v1/quality/profile` — samples a pipeline node and returns per-column statistics.
#[utoipa::path(
    post,
    path = "/quality/profile",
    tag = "quality",
    request_body = ProfileRequest,
    responses(
        (status = 200, description = "Column statistics profile", body = ProfileReport),
        (status = 400, description = "Invalid request", body = crate::error::ErrorBody),
    )
)]
async fn profile_pipeline(
    State(st): State<QualityState>,
    Json(req): Json<ProfileRequest>,
) -> Result<Json<ProfileReport>, ApiError> {
    let limit = req
        .limit
        .unwrap_or(DEFAULT_SAMPLE_LIMIT)
        .clamp(1, MAX_SAMPLE_LIMIT);
    let (node, batches) = sample_pipeline(
        &st,
        req.pipeline_path.as_deref(),
        req.definition.as_deref(),
        req.node.as_deref(),
        limit,
        req.env,
        req.params,
    )
    .await?;

    let (row_count, columns) = profile_batches(&batches);
    Ok(Json(ProfileReport {
        pipeline_path: req.pipeline_path,
        node,
        row_count,
        column_count: columns.len(),
        columns,
    }))
}

/// `GET /api/v1/quality/rules` — lists all reusable data quality rules.
#[utoipa::path(
    get,
    path = "/quality/rules",
    tag = "quality",
    responses(
        (status = 200, description = "Reusable quality rules", body = Vec<QualityRule>),
    )
)]
async fn list_rules(State(st): State<QualityState>) -> Result<Json<Vec<QualityRule>>, ApiError> {
    st.store.list_rules().map(Json).map_err(map_err)
}

/// `POST /api/v1/quality/rules` — creates or updates a reusable quality rule.
#[utoipa::path(
    post,
    path = "/quality/rules",
    tag = "quality",
    request_body = QualityRule,
    responses(
        (status = 201, description = "Quality rule saved", body = QualityRule),
        (status = 400, description = "Invalid quality rule", body = crate::error::ErrorBody),
    )
)]
async fn upsert_rule(
    State(st): State<QualityState>,
    Json(rule): Json<QualityRule>,
) -> Result<(StatusCode, Json<QualityRule>), ApiError> {
    let saved = st.store.upsert_rule(rule).map_err(map_err)?;
    Ok((StatusCode::CREATED, Json(saved)))
}

/// `DELETE /api/v1/quality/rules/{id}` — deletes a reusable quality rule.
#[utoipa::path(
    delete,
    path = "/quality/rules/{id}",
    tag = "quality",
    params(("id" = String, Path, description = "Quality rule ID")),
    responses(
        (status = 204, description = "Quality rule deleted"),
        (status = 404, description = "Rule not found", body = crate::error::ErrorBody),
    )
)]
async fn delete_rule(
    State(st): State<QualityState>,
    Path(id): Path<String>,
) -> Result<StatusCode, ApiError> {
    st.store.delete_rule(&id).map_err(map_err)?;
    Ok(StatusCode::NO_CONTENT)
}

/// `POST /api/v1/quality/evaluate` — evaluates reusable rules against a
/// pipeline node's output and persists the report.
#[utoipa::path(
    post,
    path = "/quality/evaluate",
    tag = "quality",
    request_body = EvaluateQualityRequest,
    responses(
        (status = 200, description = "Quality evaluation report", body = QualityReport),
        (status = 400, description = "Invalid request", body = crate::error::ErrorBody),
    )
)]
async fn evaluate_quality(
    State(st): State<QualityState>,
    Json(req): Json<EvaluateQualityRequest>,
) -> Result<Json<QualityReport>, ApiError> {
    let all_rules = st.store.list_rules().map_err(map_err)?;
    let selected: Vec<QualityRule> = if req.rule_ids.is_empty() {
        all_rules
    } else {
        all_rules
            .into_iter()
            .filter(|r| req.rule_ids.contains(&r.id))
            .collect()
    };

    let limit = req
        .limit
        .unwrap_or(DEFAULT_SAMPLE_LIMIT)
        .clamp(1, MAX_SAMPLE_LIMIT);
    let (node, batches) = sample_pipeline(
        &st,
        req.pipeline_path.as_deref(),
        req.definition.as_deref(),
        req.node.as_deref(),
        limit,
        req.env,
        req.params,
    )
    .await?;

    let total_rows: u64 = batches.iter().map(|b| b.num_rows() as u64).sum();
    let results = evaluate_rules(&selected, &batches);
    let passed_rules = results.iter().filter(|r| r.passed).count();
    let failed_rules = results.len() - passed_rules;

    let report = QualityReport {
        id: uuid::Uuid::now_v7().to_string(),
        pipeline_path: req.pipeline_path,
        node,
        evaluated_at: chrono::Utc::now().to_rfc3339(),
        total_rows,
        passed: failed_rules == 0,
        passed_rules,
        failed_rules,
        results,
    };
    st.store.record_report(&report).map_err(map_err)?;
    Ok(Json(report))
}

/// `GET /api/v1/quality/reports` — lists recent quality evaluation reports.
#[utoipa::path(
    get,
    path = "/quality/reports",
    tag = "quality",
    responses(
        (status = 200, description = "Recent quality evaluation reports", body = Vec<QualityReport>),
    )
)]
async fn list_reports(
    State(st): State<QualityState>,
) -> Result<Json<Vec<QualityReport>>, ApiError> {
    st.store.list_reports().map(Json).map_err(map_err)
}

/// Samples up to `limit` rows from a pipeline node (by file path or inline YAML).
async fn sample_pipeline(
    st: &QualityState,
    pipeline_path: Option<&str>,
    definition: Option<&str>,
    node: Option<&str>,
    limit: usize,
    env: Option<String>,
    params: BTreeMap<String, Value>,
) -> Result<(String, Vec<RecordBatch>), ApiError> {
    let src = match (pipeline_path, definition) {
        (_, Some(yaml)) if !yaml.trim().is_empty() => yaml.to_string(),
        (Some(path), _) => {
            crate::files::check_path(path)?;
            std::fs::read_to_string(st.project.dir.join(path)).map_err(|_| ApiError {
                status: StatusCode::NOT_FOUND,
                code: "pipeline_not_found",
                message: format!("Pipeline file `{path}` not found."),
                issues: None,
            })?
        }
        _ => {
            return Err(ApiError {
                status: StatusCode::BAD_REQUEST,
                code: "invalid_request",
                message: "Give `pipeline_path` or `definition`.".to_string(),
                issues: None,
            });
        }
    };

    let registry = Registry::builtin();
    let def = registry.load(&src)?;
    let target_node = match node.filter(|n| !n.trim().is_empty()) {
        Some(n) => n.to_string(),
        None => match &def {
            Definition::Pipeline(p) => {
                p.nodes
                    .last()
                    .map(|n| n.id.clone())
                    .ok_or_else(|| ApiError {
                        status: StatusCode::BAD_REQUEST,
                        code: "empty_pipeline",
                        message: "Pipeline has no nodes.".to_string(),
                        issues: None,
                    })?
            }
            Definition::Workflow(_) => {
                return Err(ApiError {
                    status: StatusCode::BAD_REQUEST,
                    code: "not_a_pipeline",
                    message: "Profiling and quality checks require a Pipeline definition."
                        .to_string(),
                    issues: None,
                });
            }
        },
    };

    let run_req = RunRequest {
        path: pipeline_path.map(String::from),
        definition: definition.map(String::from),
        params,
        env,
        timeout: None,
        breakpoints: Vec::new(),
        labels: Vec::new(),
    };
    let mut ctx = run_context(&run_req, &st.files, &st.secrets, &st.project.dir).await?;
    if let Some(p) = pipeline_path {
        let parent = std::path::Path::new(p)
            .parent()
            .unwrap_or_else(|| std::path::Path::new(""));
        ctx = ctx.with_definition_dir(st.project.dir.join(parent));
    }

    let preview_req = PreviewRequest {
        node: target_node.clone(),
        port: None,
        errors: false,
        limit,
    };
    let out = preview(
        &registry,
        &def,
        &ctx,
        &preview_req,
        &CancellationToken::new(),
    )
    .await?;
    if let Some(fail) = out.failure() {
        return Err(ApiError {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            code: "pipeline_failed",
            message: fail.summary.clone(),
            issues: None,
        });
    }
    Ok((target_node, out.batches))
}
