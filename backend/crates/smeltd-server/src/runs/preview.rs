//! `POST /api/v1/preview`: the first records one node of a pipeline sends,
//! for Studio's data grid. Same engine code as `smeltd preview`: only the
//! node and what feeds it run, nothing downstream writes anything.

use std::collections::BTreeMap;

use arrow_array::RecordBatch;
use axum::Json;
use axum::extract::State;
use axum::http::StatusCode;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use smeltd_core::Diagnostic;
use smeltd_engine::StepReport;
use smeltd_engine::preview::{self, PreviewRequest};

use utoipa::ToSchema;

use super::RunsState;
use super::request::{self, Loaded, RunRequest, api_error};
use crate::error::ApiError;

/// Records a preview returns when the request doesn't say.
const LIMIT_DEFAULT: usize = 100;
/// Most records one preview returns.
const LIMIT_MAX: usize = 10_000;

/// Body of `POST /preview`: what to load, like `POST /runs`, plus the node.
#[derive(Debug, Default, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct PreviewBody {
    /// Project-relative pipeline file.
    #[serde(default)]
    pub path: Option<String>,
    /// YAML of an unsaved pipeline (a Studio draft); with `path`, the draft
    /// of that file (relative file names start at its folder).
    #[serde(default)]
    pub definition: Option<String>,
    /// Values for `${NAME}`.
    #[serde(default)]
    #[schema(value_type = Object)]
    pub params: BTreeMap<String, Value>,
    /// Environment (`env/<NAME>.yaml`).
    #[serde(default)]
    pub env: Option<String>,
    /// Id of the node whose output is shown.
    pub node: String,
    /// Output port, for nodes with several outputs.
    #[serde(default)]
    pub port: Option<String>,
    /// Show the records the node rejects instead.
    #[serde(default)]
    pub errors: bool,
    /// Most records (default 100, at most 10000).
    #[serde(default)]
    pub limit: Option<usize>,
}

/// One field of the previewed records.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct Column {
    /// Field name.
    pub name: String,
    /// Its type, e.g. `Int64`, `Utf8`, `Timestamp(Microsecond, None)`.
    #[serde(rename = "type")]
    pub data_type: String,
    /// Whether it may be null.
    pub nullable: bool,
}

/// Answer of `POST /preview`. A node failing is still a 200: `error` says
/// why and `steps` what every node did, which is what Studio shows.
#[derive(Debug, Serialize, ToSchema)]
pub struct PreviewAnswer {
    /// Previewed node.
    pub node: String,
    /// Fields of the records, in order. Empty when no record came.
    pub columns: Vec<Column>,
    /// The records, one JSON object each, nulls kept.
    #[schema(value_type = Vec<Object>)]
    pub records: Vec<Value>,
    /// Whether the node's output ended before `limit`: `records` is all of it.
    pub complete: bool,
    /// What the node and those feeding it did.
    pub steps: Vec<StepReport>,
    /// The first problem of a node that failed.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<Diagnostic>,
    /// The server stopped the preview (shutdown).
    pub cancelled: bool,
}

/// `POST /preview`: runs the part of the pipeline that feeds `node` until
/// it has `limit` records. Stops when the client goes away.
///
/// # Errors
/// Those of `POST /runs` before running (400/404/422/500), 422 when the
/// definition is a workflow or the node or port doesn't exist.
#[utoipa::path(post, path = "/preview", tag = "runs", operation_id = "preview_node",
    request_body = PreviewBody, responses((status = 200, body = PreviewAnswer)))]
pub async fn preview(
    State(st): State<RunsState>,
    Json(body): Json<PreviewBody>,
) -> Result<Json<PreviewAnswer>, ApiError> {
    let run_req = RunRequest {
        path: body.path,
        definition: body.definition,
        params: body.params,
        env: body.env,
        timeout: None,
        breakpoints: Vec::new(),
        labels: Vec::new(),
    };
    let Loaded {
        def,
        ctx,
        registry,
        src,
    } = request::load(&run_req, &st.files, &st.secrets, &st.project.dir).await?;
    let req = PreviewRequest {
        node: body.node,
        port: body.port,
        errors: body.errors,
        limit: body.limit.unwrap_or(LIMIT_DEFAULT).min(LIMIT_MAX),
    };
    let cancel = st.runs.shutdown_token();
    // Axum drops this future when the client disconnects; the guard then
    // stops the preview's node tasks too.
    let _stop_on_drop = cancel.clone().drop_guard();
    let p = preview::preview(&registry, &def, &ctx, &req, &cancel)
        .await
        .map_err(|e| request::with_lines(e, &src))?;
    let error = p.failure().cloned();
    Ok(Json(PreviewAnswer {
        columns: columns(&p.batches),
        records: records(&p.batches)?,
        node: req.node,
        complete: p.complete,
        steps: p.steps,
        error,
        cancelled: p.cancelled,
    }))
}

/// The fields of `batches` (all share one schema).
pub(super) fn columns(batches: &[RecordBatch]) -> Vec<Column> {
    batches.first().map_or_else(Vec::new, |b| {
        b.schema()
            .fields()
            .iter()
            .map(|f| Column {
                name: f.name().clone(),
                data_type: f.data_type().to_string(),
                nullable: f.is_nullable(),
            })
            .collect()
    })
}

/// `batches` as JSON objects, nulls kept so every record has every field.
/// Same encoding as `smeltd preview --format json`.
///
/// # Errors
/// 500 when a value can't be encoded.
pub(super) fn records(batches: &[RecordBatch]) -> Result<Vec<Value>, ApiError> {
    let encode = || -> Result<Vec<Value>, Box<dyn std::error::Error>> {
        let mut w = arrow_json::WriterBuilder::new()
            .with_explicit_nulls(true)
            .build::<_, arrow_json::writer::JsonArray>(Vec::new());
        for b in batches {
            w.write(b)?;
        }
        w.finish()?;
        let bytes = w.into_inner();
        if bytes.is_empty() {
            return Ok(Vec::new());
        }
        Ok(serde_json::from_slice(&bytes)?)
    };
    encode().map_err(|e| {
        let msg = format!("Can't encode the previewed records: {e}");
        api_error(StatusCode::INTERNAL_SERVER_ERROR, "encode_failed", msg)
    })
}
