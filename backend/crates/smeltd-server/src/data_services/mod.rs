//! Virtual Data Services API (`/api/v1/data-services/*`): exposes pipeline
//! outputs as cacheable REST endpoints and ad-hoc read-only SQL virtual tables
//! powered by embedded DataFusion.

pub mod store;
#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_json::LineDelimitedWriter;
use axum::Json;
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use datafusion::prelude::{SessionConfig, SessionContext};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use smeltd_engine::Registry;
use smeltd_engine::preview::{PreviewRequest, preview};
use smeltd_engine::secrets::StoreLocation;
use smeltd_spec::Definition;
use tokio_util::sync::CancellationToken;
use utoipa::ToSchema;
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;

use crate::error::ApiError;
use crate::files::Files;
use crate::project::Project;
use crate::runs::{RunRequest, run_context};

pub use store::{DataService, DataServiceError, DataServiceStore};

/// Maximum rows collected per Data Service execution.
const MAX_SERVICE_ROWS: usize = 50_000;
/// Default REST query row limit.
const DEFAULT_REST_LIMIT: usize = 100;
/// DataFusion setting preserving exact column casing.
const IDENT_NORMALIZATION: &str = "datafusion.sql_parser.enable_ident_normalization";

/// Shared state for `/api/v1/data-services/*` endpoints.
#[derive(Clone)]
pub struct DataServiceState {
    /// Persistent data service registry & TTL cache.
    pub store: Arc<DataServiceStore>,
    /// Project folder handle.
    pub project: Arc<Project>,
    /// Project file store.
    pub files: Arc<Files>,
    /// Secret store location.
    pub secrets: StoreLocation,
}

/// Request body for `POST /api/v1/data-services/{id}/sql`.
#[derive(Debug, Clone, Deserialize, ToSchema)]
pub struct VirtualSqlRequest {
    /// Read-only `SELECT` SQL query referencing the service ID (or `data`) as table name.
    pub sql: String,
    /// Optional run parameters forwarded to the backing pipeline.
    #[serde(default)]
    #[schema(value_type = Object)]
    pub params: BTreeMap<String, Value>,
}

/// Query result returned by both REST (`/query`) and SQL (`/sql`) data service endpoints.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct DataServiceResult {
    /// Data service ID.
    pub service_id: String,
    /// Output column names in order.
    pub columns: Vec<String>,
    /// Output rows as JSON objects.
    #[schema(value_type = Vec<Object>)]
    pub rows: Vec<Value>,
    /// Total rows before `limit`/`offset` pagination (or total SQL result rows).
    pub total: usize,
    /// Whether the backing pipeline output was served from the TTL cache.
    pub cached: bool,
}

/// Maps [`DataServiceError`] into an HTTP [`ApiError`].
fn map_err(err: DataServiceError) -> ApiError {
    match err {
        DataServiceError::Invalid(msg) => ApiError {
            status: StatusCode::BAD_REQUEST,
            code: "invalid_data_service",
            message: msg,
            issues: None,
        },
        DataServiceError::NotFound(id) => ApiError {
            status: StatusCode::NOT_FOUND,
            code: "data_service_not_found",
            message: format!("Data service `{id}` not found."),
            issues: None,
        },
        DataServiceError::Io(msg) => ApiError {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            code: "data_service_store_error",
            message: msg,
            issues: None,
        },
    }
}

/// Returns the `/data-services` routes for mounting under `/api/v1`.
pub fn routes(state: DataServiceState) -> OpenApiRouter {
    OpenApiRouter::new()
        .routes(routes!(list_services, upsert_service))
        .routes(routes!(get_service, delete_service))
        .routes(routes!(query_rest))
        .routes(routes!(query_sql))
        .with_state(state)
}

/// `GET /api/v1/data-services` — lists all registered virtual data services.
#[utoipa::path(
    get,
    path = "/data-services",
    tag = "data-services",
    responses(
        (status = 200, description = "Registered data services", body = Vec<DataService>),
    )
)]
async fn list_services(
    State(st): State<DataServiceState>,
) -> Result<Json<Vec<DataService>>, ApiError> {
    st.store.list().map(Json).map_err(map_err)
}

/// `POST /api/v1/data-services` — registers or updates a virtual data service.
#[utoipa::path(
    post,
    path = "/data-services",
    tag = "data-services",
    request_body = DataService,
    responses(
        (status = 201, description = "Data service saved", body = DataService),
        (status = 400, description = "Invalid data service", body = crate::error::ErrorBody),
    )
)]
async fn upsert_service(
    State(st): State<DataServiceState>,
    Json(svc): Json<DataService>,
) -> Result<(StatusCode, Json<DataService>), ApiError> {
    let saved = st.store.upsert(svc).map_err(map_err)?;
    Ok((StatusCode::CREATED, Json(saved)))
}

/// `GET /api/v1/data-services/{id}` — returns one data service definition.
#[utoipa::path(
    get,
    path = "/data-services/{id}",
    tag = "data-services",
    params(("id" = String, Path, description = "Data service ID")),
    responses(
        (status = 200, description = "Data service definition", body = DataService),
        (status = 404, description = "Not found", body = crate::error::ErrorBody),
    )
)]
async fn get_service(
    State(st): State<DataServiceState>,
    Path(id): Path<String>,
) -> Result<Json<DataService>, ApiError> {
    st.store.get(&id).map(Json).map_err(map_err)
}

/// `DELETE /api/v1/data-services/{id}` — deletes a data service and evicts its cache.
#[utoipa::path(
    delete,
    path = "/data-services/{id}",
    tag = "data-services",
    params(("id" = String, Path, description = "Data service ID")),
    responses(
        (status = 204, description = "Data service deleted"),
        (status = 404, description = "Not found", body = crate::error::ErrorBody),
    )
)]
async fn delete_service(
    State(st): State<DataServiceState>,
    Path(id): Path<String>,
) -> Result<StatusCode, ApiError> {
    st.store.delete(&id).map_err(map_err)?;
    Ok(StatusCode::NO_CONTENT)
}

/// `GET /api/v1/data-services/{id}/query` — queries a data service over REST
/// with optional `limit`, `offset`, and pipeline parameter query strings.
#[utoipa::path(
    get,
    path = "/data-services/{id}/query",
    tag = "data-services",
    params(("id" = String, Path, description = "Data service ID")),
    responses(
        (status = 200, description = "Virtual REST query result", body = DataServiceResult),
        (status = 404, description = "Not found", body = crate::error::ErrorBody),
    )
)]
async fn query_rest(
    State(st): State<DataServiceState>,
    Path(id): Path<String>,
    Query(mut query_params): Query<HashMap<String, String>>,
) -> Result<Json<DataServiceResult>, ApiError> {
    let svc = st.store.get(&id).map_err(map_err)?;
    let limit = query_params
        .remove("limit")
        .and_then(|v| v.parse::<usize>().ok())
        .unwrap_or(DEFAULT_REST_LIMIT)
        .min(MAX_SERVICE_ROWS);
    let offset = query_params
        .remove("offset")
        .and_then(|v| v.parse::<usize>().ok())
        .unwrap_or(0);

    let mut params = svc.default_params.clone();
    for (k, v) in query_params {
        params.insert(k, Value::String(v));
    }

    let (batches, cached) = materialize_service(&st, &svc, params).await?;
    let (columns, all_rows) = batches_to_json(&batches)?;
    let total = all_rows.len();
    let rows = all_rows.into_iter().skip(offset).take(limit).collect();

    Ok(Json(DataServiceResult {
        service_id: svc.id,
        columns,
        rows,
        total,
        cached,
    }))
}

/// `POST /api/v1/data-services/{id}/sql` — executes an ad-hoc read-only
/// `SELECT` query against the pipeline's output via embedded DataFusion.
#[utoipa::path(
    post,
    path = "/data-services/{id}/sql",
    tag = "data-services",
    params(("id" = String, Path, description = "Data service ID")),
    request_body = VirtualSqlRequest,
    responses(
        (status = 200, description = "Virtual SQL query result", body = DataServiceResult),
        (status = 400, description = "Invalid or non-read-only SQL", body = crate::error::ErrorBody),
        (status = 404, description = "Not found", body = crate::error::ErrorBody),
    )
)]
async fn query_sql(
    State(st): State<DataServiceState>,
    Path(id): Path<String>,
    Json(req): Json<VirtualSqlRequest>,
) -> Result<Json<DataServiceResult>, ApiError> {
    let svc = st.store.get(&id).map_err(map_err)?;
    validate_read_only_sql(&req.sql)?;

    let mut params = svc.default_params.clone();
    for (k, v) in req.params {
        params.insert(k, v);
    }

    let (batches, cached) = materialize_service(&st, &svc, params).await?;

    let cfg = SessionConfig::new().set_bool(IDENT_NORMALIZATION, false);
    let ctx = SessionContext::new_with_config(cfg);

    let combined = concat_batches_or_empty(&batches)?;
    ctx.register_batch(&svc.id, combined.clone())
        .map_err(|e| ApiError {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            code: "sql_register_error",
            message: format!("Could not register virtual table `{}`: {e}", svc.id),
            issues: None,
        })?;
    if svc.id != "data" {
        let _ = ctx.register_batch("data", combined);
    }

    let df = ctx.sql(&req.sql).await.map_err(|e| ApiError {
        status: StatusCode::BAD_REQUEST,
        code: "invalid_sql",
        message: format!("SQL planning failed: {e}"),
        issues: None,
    })?;
    let out_batches = df.collect().await.map_err(|e| ApiError {
        status: StatusCode::BAD_REQUEST,
        code: "sql_execution_error",
        message: format!("SQL execution failed: {e}"),
        issues: None,
    })?;

    let (columns, rows) = batches_to_json(&out_batches)?;
    let total = rows.len();

    Ok(Json(DataServiceResult {
        service_id: svc.id,
        columns,
        rows,
        total,
        cached,
    }))
}

/// Ensures `sql` is a single read-only `SELECT` or `WITH ... SELECT` statement.
pub(crate) fn validate_read_only_sql(sql: &str) -> Result<(), ApiError> {
    let trimmed = sql.trim();
    if trimmed.is_empty() {
        return Err(ApiError {
            status: StatusCode::BAD_REQUEST,
            code: "invalid_sql",
            message: "SQL query must not be empty.".to_string(),
            issues: None,
        });
    }
    let upper = trimmed.to_ascii_uppercase();
    if !upper.starts_with("SELECT ") && !upper.starts_with("WITH ") {
        return Err(ApiError {
            status: StatusCode::BAD_REQUEST,
            code: "read_only_sql",
            message: "Only read-only SELECT / WITH queries are permitted on virtual data services."
                .to_string(),
            issues: None,
        });
    }
    // Reject multi-statement injections or DDL/DML keywords.
    let without_trailing = trimmed.trim_end_matches(';');
    if without_trailing.contains(';') {
        return Err(ApiError {
            status: StatusCode::BAD_REQUEST,
            code: "read_only_sql",
            message: "Multiple SQL statements are not permitted.".to_string(),
            issues: None,
        });
    }
    Ok(())
}

/// Runs (or retrieves from TTL cache) the backing pipeline's Arrow [`RecordBatch`]es.
async fn materialize_service(
    st: &DataServiceState,
    svc: &DataService,
    params: BTreeMap<String, Value>,
) -> Result<(Vec<RecordBatch>, bool), ApiError> {
    let params_key = serde_json::to_string(&params).unwrap_or_default();
    let cache_key = format!("{}:{params_key}", svc.id);
    if svc.cache_ttl_secs > 0
        && let Some(hit) = st.store.cache_get(&cache_key)
    {
        return Ok((hit, true));
    }

    crate::files::check_path(&svc.pipeline_path)?;
    let src =
        std::fs::read_to_string(st.project.dir.join(&svc.pipeline_path)).map_err(|_| ApiError {
            status: StatusCode::NOT_FOUND,
            code: "pipeline_not_found",
            message: format!("Pipeline file `{}` not found.", svc.pipeline_path),
            issues: None,
        })?;

    let registry = Registry::builtin();
    let def = registry.load(&src)?;
    let target_node = match &svc.output_node {
        Some(n) => n.clone(),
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
                    message: "Data services must reference a Pipeline definition.".to_string(),
                    issues: None,
                });
            }
        },
    };

    let run_req = RunRequest {
        path: Some(svc.pipeline_path.clone()),
        definition: None,
        params,
        env: svc.env.clone(),
        timeout: None,
        breakpoints: Vec::new(),
        labels: Vec::new(),
    };
    let mut ctx = run_context(&run_req, &st.files, &st.secrets, &st.project.dir).await?;
    let parent = std::path::Path::new(&svc.pipeline_path)
        .parent()
        .unwrap_or_else(|| std::path::Path::new(""));
    ctx = ctx.with_definition_dir(st.project.dir.join(parent));

    let preview_req = PreviewRequest {
        node: target_node,
        port: None,
        errors: false,
        limit: MAX_SERVICE_ROWS,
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

    st.store
        .cache_put(cache_key, out.batches.clone(), svc.cache_ttl_secs);
    Ok((out.batches, false))
}

/// Concatenates batches into a single [`RecordBatch`] for DataFusion registration.
fn concat_batches_or_empty(batches: &[RecordBatch]) -> Result<RecordBatch, ApiError> {
    if batches.is_empty() {
        return Ok(RecordBatch::new_empty(Arc::new(
            arrow_schema::Schema::empty(),
        )));
    }
    if batches.len() == 1 {
        return Ok(batches[0].clone());
    }
    let schema = batches[0].schema();
    arrow_select::concat::concat_batches(&schema, batches).map_err(|e| ApiError {
        status: StatusCode::INTERNAL_SERVER_ERROR,
        code: "batch_concat_error",
        message: format!("Failed to combine batches: {e}"),
        issues: None,
    })
}

/// Converts Arrow [`RecordBatch`]es into column names and JSON row objects.
fn batches_to_json(batches: &[RecordBatch]) -> Result<(Vec<String>, Vec<Value>), ApiError> {
    let columns: Vec<String> = batches
        .first()
        .map(|b| {
            b.schema()
                .fields()
                .iter()
                .map(|f| f.name().clone())
                .collect()
        })
        .unwrap_or_default();

    let mut rows = Vec::new();
    for batch in batches {
        if batch.num_rows() == 0 {
            continue;
        }
        let mut buf = Vec::new();
        {
            let mut writer = LineDelimitedWriter::new(&mut buf);
            writer.write(batch).map_err(|e| ApiError {
                status: StatusCode::INTERNAL_SERVER_ERROR,
                code: "json_encode_error",
                message: format!("Failed to serialize records: {e}"),
                issues: None,
            })?;
            writer.finish().map_err(|e| ApiError {
                status: StatusCode::INTERNAL_SERVER_ERROR,
                code: "json_encode_error",
                message: format!("Failed to finish JSON serialization: {e}"),
                issues: None,
            })?;
        }
        let text = String::from_utf8(buf).unwrap_or_default();
        for line in text.lines() {
            if let Ok(val) = serde_json::from_str::<Value>(line) {
                rows.push(val);
            }
        }
    }
    Ok((columns, rows))
}
