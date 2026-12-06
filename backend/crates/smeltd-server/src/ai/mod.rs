//! Optional AI Assist API (`/api/v1/ai/*`):
//! - `POST /api/v1/ai/generate-pipeline`: generates a validated `smeltd/v1` YAML pipeline from a description
//! - `POST /api/v1/ai/explain-error`: explains a run or validation error with concrete fixes
//! - `POST /api/v1/ai/suggest-mapping`: suggests column mappings between source and target schemas
//!
//! Uses any OpenAI-compatible chat completions endpoint when `SMELTD_AI_ENDPOINT`
//! or `SMELTD_AI_API_KEY` is configured, and falls back to a deterministic local
//! heuristic engine when offline.

#[cfg(test)]
mod tests;

use std::sync::Arc;
use std::time::Duration;

use axum::Json;
use axum::extract::State;
use axum::http::StatusCode;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use smeltd_engine::Registry;
use utoipa::ToSchema;
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;

use crate::error::ApiError;

/// Default OpenAI-compatible base URL.
const DEFAULT_AI_ENDPOINT: &str = "https://api.openai.com/v1";
/// Default model name when `SMELTD_AI_MODEL` is unset.
const DEFAULT_AI_MODEL: &str = "gpt-4o-mini";

/// Runtime configuration for optional external OpenAI-compatible AI assist.
#[derive(Debug, Clone, Default)]
pub struct AiConfig {
    /// Base URL for `/chat/completions` (e.g. `https://api.openai.com/v1` or `http://localhost:11434/v1`).
    pub endpoint: Option<String>,
    /// Optional Bearer API key.
    pub api_key: Option<String>,
    /// Model identifier.
    pub model: String,
}

impl AiConfig {
    /// Loads [`AiConfig`] from `SMELTD_AI_*` environment variables.
    pub fn from_env() -> Self {
        let endpoint = std::env::var("SMELTD_AI_ENDPOINT")
            .ok()
            .filter(|s| !s.trim().is_empty());
        let api_key = std::env::var("SMELTD_AI_API_KEY")
            .ok()
            .filter(|s| !s.trim().is_empty());
        let model = std::env::var("SMELTD_AI_MODEL")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| DEFAULT_AI_MODEL.to_string());
        Self {
            endpoint,
            api_key,
            model,
        }
    }

    /// Returns `true` if an external OpenAI-compatible endpoint is configured.
    fn is_remote_enabled(&self) -> bool {
        self.endpoint.is_some() || self.api_key.is_some()
    }
}

/// Shared state for `/api/v1/ai/*` endpoints.
#[derive(Clone)]
pub struct AiState {
    /// Provider configuration.
    pub config: Arc<AiConfig>,
    /// Shared HTTP client.
    pub http: reqwest::Client,
}

impl AiState {
    /// Creates an [`AiState`] from `config`.
    pub fn new(config: AiConfig) -> Self {
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(30))
            .build()
            .unwrap_or_else(|_| reqwest::Client::new());
        Self {
            config: Arc::new(config),
            http,
        }
    }
}

/// Request body for `POST /api/v1/ai/generate-pipeline`.
#[derive(Debug, Clone, Deserialize, ToSchema)]
pub struct GeneratePipelineRequest {
    /// Natural-language description of what the pipeline should do.
    pub description: String,
    /// Optional hint for the source format/type (e.g. `"csv"`, `"parquet"`, `"postgres"`).
    #[serde(default)]
    pub source_hint: Option<String>,
    /// Optional hint for the sink format/type (e.g. `"parquet"`, `"csv"`, `"json"`).
    #[serde(default)]
    pub sink_hint: Option<String>,
}

/// Response body for `POST /api/v1/ai/generate-pipeline`.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct GeneratePipelineResponse {
    /// Generated `apiVersion: smeltd/v1` YAML pipeline.
    pub yaml: String,
    /// Whether the generated YAML passed `Registry::builtin().load(...)` validation.
    pub valid: bool,
    /// Provider used (`"llm"` or `"offline"`).
    pub provider: String,
    /// Short summary of the generated pipeline.
    pub summary: String,
}

/// Request body for `POST /api/v1/ai/explain-error`.
#[derive(Debug, Clone, Deserialize, ToSchema)]
pub struct ExplainErrorRequest {
    /// Error message or diagnostic text from a run or validation.
    pub error: String,
    /// Optional node type or YAML snippet for extra context.
    #[serde(default)]
    pub context: Option<String>,
}

/// Response body for `POST /api/v1/ai/explain-error`.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct ExplainErrorResponse {
    /// Plain-language explanation of the root cause.
    pub explanation: String,
    /// Concrete, actionable fix suggestions.
    pub suggested_fixes: Vec<String>,
    /// Provider used (`"llm"` or `"offline"`).
    pub provider: String,
}

/// Request body for `POST /api/v1/ai/suggest-mapping`.
#[derive(Debug, Clone, Deserialize, ToSchema)]
pub struct SuggestMappingRequest {
    /// Incoming column names from the source schema.
    pub source_columns: Vec<String>,
    /// Desired column names in the target schema.
    pub target_columns: Vec<String>,
}

/// One suggested source-to-target column mapping.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct ColumnMapping {
    /// Matched source column name.
    pub source: String,
    /// Target column name.
    pub target: String,
    /// Match confidence score in `0.0..=1.0`.
    pub confidence: f64,
    /// Brief rationale (e.g. `"exact match"`, `"normalized name match"`, `"fuzzy similarity"`).
    pub reason: String,
}

/// Response body for `POST /api/v1/ai/suggest-mapping`.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct SuggestMappingResponse {
    /// Suggested column mappings sorted by target order.
    pub mappings: Vec<ColumnMapping>,
    /// Provider used (`"llm"` or `"offline"`).
    pub provider: String,
}

/// Returns the `/ai` routes for mounting under `/api/v1`.
pub fn routes(state: AiState) -> OpenApiRouter {
    OpenApiRouter::new()
        .routes(routes!(generate_pipeline))
        .routes(routes!(explain_error))
        .routes(routes!(suggest_mapping))
        .with_state(state)
}

/// `POST /api/v1/ai/generate-pipeline` — generates a validated Smeltd YAML pipeline from a description.
#[utoipa::path(
    post,
    path = "/ai/generate-pipeline",
    tag = "ai",
    request_body = GeneratePipelineRequest,
    responses(
        (status = 200, description = "Generated pipeline YAML", body = GeneratePipelineResponse),
        (status = 400, description = "Blank description", body = crate::error::ErrorBody),
    )
)]
async fn generate_pipeline(
    State(st): State<AiState>,
    Json(req): Json<GeneratePipelineRequest>,
) -> Result<Json<GeneratePipelineResponse>, ApiError> {
    if req.description.trim().is_empty() {
        return Err(ApiError {
            status: StatusCode::BAD_REQUEST,
            code: "invalid_request",
            message: "`description` must not be blank.".to_string(),
            issues: None,
        });
    }

    if st.config.is_remote_enabled() {
        let prompt = format!(
            "Generate a valid Smeltd YAML pipeline (`apiVersion: smeltd/v1`, `kind: Pipeline`) for: {}. Source hint: {:?}, sink hint: {:?}. Return ONLY raw YAML.",
            req.description, req.source_hint, req.sink_hint
        );
        if let Ok(raw) = call_chat_completion(&st, &prompt).await {
            let yaml = strip_code_fences(&raw);
            let valid = Registry::builtin().load(&yaml).is_ok();
            return Ok(Json(GeneratePipelineResponse {
                yaml,
                valid,
                provider: "llm".to_string(),
                summary: format!("Generated pipeline for: {}", req.description.trim()),
            }));
        }
    }

    let yaml = offline_generate_pipeline(&req);
    let valid = Registry::builtin().load(&yaml).is_ok();
    Ok(Json(GeneratePipelineResponse {
        yaml,
        valid,
        provider: "offline".to_string(),
        summary: format!(
            "Generated template pipeline for: {}",
            req.description.trim()
        ),
    }))
}

/// `POST /api/v1/ai/explain-error` — explains a run or validation error and proposes fixes.
#[utoipa::path(
    post,
    path = "/ai/explain-error",
    tag = "ai",
    request_body = ExplainErrorRequest,
    responses(
        (status = 200, description = "Error explanation and fix suggestions", body = ExplainErrorResponse),
        (status = 400, description = "Blank error message", body = crate::error::ErrorBody),
    )
)]
async fn explain_error(
    State(st): State<AiState>,
    Json(req): Json<ExplainErrorRequest>,
) -> Result<Json<ExplainErrorResponse>, ApiError> {
    if req.error.trim().is_empty() {
        return Err(ApiError {
            status: StatusCode::BAD_REQUEST,
            code: "invalid_request",
            message: "`error` must not be blank.".to_string(),
            issues: None,
        });
    }

    if st.config.is_remote_enabled() {
        let prompt = format!(
            "Explain this Smeltd ETL error concisely and list 2-3 actionable fixes as JSON {{\"explanation\": \"...\", \"suggested_fixes\": [\"...\"]}}. Error: {}. Context: {:?}",
            req.error, req.context
        );
        if let Ok(raw) = call_chat_completion(&st, &prompt).await
            && let Ok(parsed) = serde_json::from_str::<Value>(&strip_code_fences(&raw))
            && let Some(explanation) = parsed["explanation"].as_str()
        {
            let fixes: Vec<String> = parsed["suggested_fixes"]
                .as_array()
                .map(|arr| {
                    arr.iter()
                        .filter_map(|v| v.as_str().map(String::from))
                        .collect()
                })
                .unwrap_or_default();
            return Ok(Json(ExplainErrorResponse {
                explanation: explanation.to_string(),
                suggested_fixes: fixes,
                provider: "llm".to_string(),
            }));
        }
    }

    let (explanation, suggested_fixes) = offline_explain_error(&req.error);
    Ok(Json(ExplainErrorResponse {
        explanation,
        suggested_fixes,
        provider: "offline".to_string(),
    }))
}

/// `POST /api/v1/ai/suggest-mapping` — suggests column mappings between source and target schemas.
#[utoipa::path(
    post,
    path = "/ai/suggest-mapping",
    tag = "ai",
    request_body = SuggestMappingRequest,
    responses(
        (status = 200, description = "Suggested column mappings", body = SuggestMappingResponse),
    )
)]
async fn suggest_mapping(
    State(st): State<AiState>,
    Json(req): Json<SuggestMappingRequest>,
) -> Json<SuggestMappingResponse> {
    let mappings = offline_suggest_mapping(&req.source_columns, &req.target_columns);
    let _ = &st.config;
    Json(SuggestMappingResponse {
        mappings,
        provider: "offline".to_string(),
    })
}

/// Calls an OpenAI-compatible `/chat/completions` endpoint and returns the assistant message text.
async fn call_chat_completion(st: &AiState, user_prompt: &str) -> Result<String, String> {
    let base = st
        .config
        .endpoint
        .as_deref()
        .unwrap_or(DEFAULT_AI_ENDPOINT)
        .trim_end_matches('/');
    let url = format!("{base}/chat/completions");

    let mut req = st.http.post(&url).json(&json!({
        "model": st.config.model,
        "temperature": 0.1,
        "messages": [
            { "role": "system", "content": "You are Smeltd AI Assistant, an expert in Smeltd YAML pipelines and data engineering." },
            { "role": "user", "content": user_prompt }
        ]
    }));
    if let Some(key) = &st.config.api_key {
        req = req.bearer_auth(key);
    }

    let resp = req
        .send()
        .await
        .map_err(|e| format!("AI request failed: {e}"))?;
    if !resp.status().is_success() {
        return Err(format!("AI endpoint returned {}", resp.status()));
    }
    let body: Value = resp
        .json()
        .await
        .map_err(|e| format!("AI JSON decode failed: {e}"))?;
    body["choices"][0]["message"]["content"]
        .as_str()
        .map(String::from)
        .ok_or_else(|| "AI response missing choices[0].message.content".to_string())
}

/// Strips optional Markdown ```yaml / ```json fences from LLM responses.
fn strip_code_fences(raw: &str) -> String {
    let trimmed = raw.trim();
    if let Some(rest) = trimmed.strip_prefix("```") {
        let after_lang = rest.split_once('\n').map(|(_, body)| body).unwrap_or(rest);
        after_lang
            .trim_end()
            .strip_suffix("```")
            .unwrap_or(after_lang)
            .trim()
            .to_string()
    } else {
        trimmed.to_string()
    }
}

/// Deterministic offline pipeline YAML generator that always produces valid `smeltd/v1` YAML.
pub(crate) fn offline_generate_pipeline(req: &GeneratePipelineRequest) -> String {
    let lower = req.description.to_ascii_lowercase();
    let src_hint = req
        .source_hint
        .as_deref()
        .unwrap_or("")
        .to_ascii_lowercase();
    let sink_hint = req.sink_hint.as_deref().unwrap_or("").to_ascii_lowercase();

    let source_yaml = if src_hint.contains("csv")
        || (src_hint.is_empty() && lower.contains("csv") && !lower.contains("to csv"))
    {
        "  - id: source\n    type: csv_file_input\n    file: input.csv\n    header: true\n    fields:\n      - { name: id, type: integer }\n      - { name: status }"
    } else if src_hint.contains("parquet")
        || (src_hint.is_empty() && lower.contains("parquet") && !lower.contains("to parquet"))
    {
        "  - id: source\n    type: parquet_input\n    file: input.parquet"
    } else {
        "  - id: source\n    type: data_grid\n    fields:\n      - { name: id, type: integer }\n      - { name: status }\n    rows:\n      - [1, \"active\"]"
    };

    let want_filter =
        lower.contains("filter") || lower.contains("where") || lower.contains("active");
    let sink_yaml = if sink_hint.contains("parquet") || lower.contains("to parquet") {
        "  - id: output\n    type: parquet_output\n    file: output.parquet"
    } else if sink_hint.contains("json") || lower.contains("json") {
        "  - id: output\n    type: json_output\n    file: output.jsonl\n    layout: lines"
    } else {
        "  - id: output\n    type: text_file_output\n    file: output.csv"
    };

    if want_filter {
        format!(
            "apiVersion: smeltd/v1\nkind: Pipeline\nname: generated_pipeline\nnodes:\n{source_yaml}\n  - id: filter\n    type: filter_records\n    condition:\n      field: status\n      op: eq\n      value: active\n{sink_yaml}\nlinks:\n  - {{ from: source, to: filter }}\n  - {{ from: filter, to: output, port: \"true\" }}\n"
        )
    } else {
        format!(
            "apiVersion: smeltd/v1\nkind: Pipeline\nname: generated_pipeline\nnodes:\n{source_yaml}\n{sink_yaml}\nlinks:\n  - {{ from: source, to: output }}\n"
        )
    }
}

/// Deterministic offline error explainer for common Smeltd failure patterns.
pub(crate) fn offline_explain_error(error: &str) -> (String, Vec<String>) {
    let lower = error.to_ascii_lowercase();
    if lower.contains("unknown key") || lower.contains("unknown field") {
        (
            "A node or task configuration contains a YAML key that is not recognized by its schema."
                .to_string(),
            vec![
                "Check the suggested valid keys listed in the error message.".to_string(),
                "Run `smeltd validate` or inspect the node's schema via `GET /api/v1/nodes`."
                    .to_string(),
            ],
        )
    } else if lower.contains("connection") || lower.contains("refused") || lower.contains("timeout")
    {
        (
            "The engine could not reach an external database, broker, or remote service."
                .to_string(),
            vec![
                "Verify the host, port, and network reachability of the connection.".to_string(),
                "Test the connection in Studio (`POST /api/v1/connections/test`) and confirm credentials/secrets exist."
                    .to_string(),
            ],
        )
    } else if lower.contains("not found") || lower.contains("no such file") {
        (
            "A referenced file, field, table, or connection could not be located.".to_string(),
            vec![
                "Verify relative file paths are relative to the definition or project root."
                    .to_string(),
                "Confirm upstream nodes emit the expected field names (check exact case)."
                    .to_string(),
            ],
        )
    } else {
        (
            format!("Execution or validation failed with: {}", error.trim()),
            vec![
                "Inspect the failing step's logs and input preview in Studio.".to_string(),
                "Validate the YAML definition before re-running.".to_string(),
            ],
        )
    }
}

/// Normalizes a column name for similarity matching (lowercase alphanumeric tokens).
fn normalize_col(name: &str) -> String {
    name.chars()
        .filter(|c| c.is_ascii_alphanumeric())
        .map(|c| c.to_ascii_lowercase())
        .collect()
}

/// Suggests column mappings from `source_columns` to `target_columns` using
/// exact, normalized, and Jaro-Winkler similarity matching.
pub(crate) fn offline_suggest_mapping(
    source_columns: &[String],
    target_columns: &[String],
) -> Vec<ColumnMapping> {
    let mut out = Vec::new();
    for target in target_columns {
        let norm_t = normalize_col(target);
        let mut best: Option<(String, f64, &'static str)> = None;

        for source in source_columns {
            let (score, reason) = if source == target {
                (1.0, "exact match")
            } else if source.eq_ignore_ascii_case(target) {
                (0.98, "case-insensitive match")
            } else if normalize_col(source) == norm_t && !norm_t.is_empty() {
                (0.95, "normalized name match")
            } else {
                let s = strsim::jaro_winkler(&normalize_col(source), &norm_t);
                (s, "fuzzy similarity")
            };

            if score >= 0.72 && best.as_ref().is_none_or(|b| score > b.1) {
                best = Some((source.clone(), (score * 100.0).round() / 100.0, reason));
            }
        }

        if let Some((source, confidence, reason)) = best {
            out.push(ColumnMapping {
                source,
                target: target.clone(),
                confidence,
                reason: reason.to_string(),
            });
        }
    }
    out
}
