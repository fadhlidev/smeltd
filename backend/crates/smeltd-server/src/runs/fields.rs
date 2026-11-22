//! `POST /api/v1/fields`: the fields one node of a pipeline sends, for
//! Studio's field picker.
//!
//! The fields are sampled, not guessed: the node and what feeds it run (as
//! for `POST /preview`) until the first batch arrives, so the answer is
//! exactly what a run sends. Nothing downstream runs. When the node sends no
//! batch at all (an empty source, or a node failing first) the fields are
//! unknown and `known` is false.

use std::collections::BTreeMap;

use axum::Json;
use axum::extract::State;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use smeltd_core::Diagnostic;
use smeltd_engine::StepReport;

use utoipa::ToSchema;

use super::RunsState;
use super::preview::{Column, PreviewBody, preview};
use crate::error::ApiError;

/// Body of `POST /fields`: what to load, like `POST /preview`, without a
/// record limit.
#[derive(Debug, Default, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct FieldsBody {
    /// Project-relative pipeline file.
    #[serde(default)]
    pub path: Option<String>,
    /// YAML of an unsaved pipeline (a Studio draft).
    #[serde(default)]
    pub definition: Option<String>,
    /// Values for `${NAME}`.
    #[serde(default)]
    #[schema(value_type = Object)]
    pub params: BTreeMap<String, Value>,
    /// Environment (`env/<NAME>.yaml`).
    #[serde(default)]
    pub env: Option<String>,
    /// Id of the node whose output fields are wanted.
    pub node: String,
    /// Output port, for nodes with several outputs.
    #[serde(default)]
    pub port: Option<String>,
    /// The fields of the records the node rejects instead.
    #[serde(default)]
    pub errors: bool,
}

/// Answer of `POST /fields`. A node failing is still a 200 with `error`.
#[derive(Debug, Serialize, ToSchema)]
pub struct FieldsAnswer {
    /// The node asked about.
    pub node: String,
    /// Whether a batch came, so `fields` is what the node sends.
    pub known: bool,
    /// Its fields in order; empty when not `known`.
    pub fields: Vec<Column>,
    /// What the node and those feeding it did.
    pub steps: Vec<StepReport>,
    /// The first problem of a node that failed.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<Diagnostic>,
}

/// `POST /fields`: samples the first batch the node sends and answers its
/// fields.
///
/// # Errors
/// Those of `POST /preview` (400/404/422/500).
#[utoipa::path(post, path = "/fields", tag = "runs", operation_id = "node_fields",
    request_body = FieldsBody, responses((status = 200, body = FieldsAnswer)))]
pub async fn fields(
    st: State<RunsState>,
    Json(body): Json<FieldsBody>,
) -> Result<Json<FieldsAnswer>, ApiError> {
    let sample = PreviewBody {
        path: body.path,
        definition: body.definition,
        params: body.params,
        env: body.env,
        node: body.node,
        port: body.port,
        errors: body.errors,
        limit: Some(1),
    };
    let Json(p) = preview(st, Json(sample)).await?;
    Ok(Json(FieldsAnswer {
        node: p.node,
        known: !p.columns.is_empty(),
        fields: p.columns,
        steps: p.steps,
        error: p.error,
    }))
}
