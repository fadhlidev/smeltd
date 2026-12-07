//! Optional AI Assist API (`/api/v1/ai/*`):
//! - `POST /api/v1/ai/generate-pipeline`: generates a validated `smeltd/v1` YAML pipeline from a description
//! - `POST /api/v1/ai/explain-error`: explains a run or validation error with concrete fixes
//! - `POST /api/v1/ai/suggest-mapping`: suggests column mappings between source and target schemas
//!
//! Grounds every remote OpenAI-compatible request with live Smeltd knowledge
//! derived directly from [`smeltd_engine::Registry::builtin`] (full node/task
//! catalog, targeted JSON Schemas + verified YAML examples, and automatic
//! validation repair retries), and falls back to a deterministic offline engine
//! when unconfigured or unreachable.

mod knowledge;
mod offline;
#[cfg(test)]
mod tests;

use std::sync::Arc;
use std::time::Duration;

use axum::Json;
use axum::extract::State;
use axum::http::StatusCode;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use utoipa::ToSchema;
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;

use crate::error::ApiError;

/// Default OpenAI-compatible base URL.
const DEFAULT_AI_ENDPOINT: &str = "https://api.openai.com/v1";
/// Default model name when `SMELTD_AI_MODEL` is unset.
const DEFAULT_AI_MODEL: &str = "gpt-4o-mini";
/// Maximum number of self-healing validation repair turns after the initial LLM draft.
const MAX_REPAIR_ATTEMPTS: usize = 2;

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

    if st.config.is_remote_enabled()
        && let Ok((yaml, valid)) = generate_pipeline_remote(&st, &req).await
    {
        return Ok(Json(GeneratePipelineResponse {
            yaml,
            valid,
            provider: "llm".to_string(),
            summary: format!("Generated pipeline for: {}", req.description.trim()),
        }));
    }

    let yaml = offline::generate_pipeline(&req);
    let valid = knowledge::validate_yaml(&yaml).is_ok();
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

/// Runs grounded remote pipeline generation with up to [`MAX_REPAIR_ATTEMPTS`]
/// automatic validation-repair turns.
async fn generate_pipeline_remote(
    st: &AiState,
    req: &GeneratePipelineRequest,
) -> Result<(String, bool), String> {
    let query = format!(
        "{} {} {}",
        req.description,
        req.source_hint.as_deref().unwrap_or(""),
        req.sink_hint.as_deref().unwrap_or("")
    );
    let docs = knowledge::relevant_step_docs(&query, 10);
    let user_prompt = format!(
        "Generate a valid Smeltd YAML pipeline (`apiVersion: smeltd/v1`, `kind: Pipeline`) for: {}.\n\
         Source hint: {:?}, sink hint: {:?}.\n\
         Return ONLY raw YAML with no prose or explanation.\n\n{docs}",
        req.description.trim(),
        req.source_hint,
        req.sink_hint
    );

    let mut messages = vec![
        json!({ "role": "system", "content": knowledge::system_prompt() }),
        json!({ "role": "user", "content": user_prompt }),
    ];

    let mut yaml = strip_code_fences(&call_chat_completion(st, &messages).await?);
    for _ in 0..MAX_REPAIR_ATTEMPTS {
        match knowledge::validate_yaml(&yaml) {
            Ok(()) => return Ok((yaml, true)),
            Err(diag) => {
                messages.push(json!({ "role": "assistant", "content": yaml }));
                messages.push(json!({
                    "role": "user",
                    "content": format!(
                        "That YAML failed Smeltd validation with:\n{diag}\n\
                         Fix every error using only valid Smeltd node types and config schema keys, and return ONLY raw YAML."
                    )
                }));
                let Ok(repaired) = call_chat_completion(st, &messages).await else {
                    break;
                };
                yaml = strip_code_fences(&repaired);
            }
        }
    }

    let valid = knowledge::validate_yaml(&yaml).is_ok();
    Ok((yaml, valid))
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
        let query = format!("{} {}", req.error, req.context.as_deref().unwrap_or(""));
        let docs = knowledge::relevant_step_docs(&query, 6);
        let prompt = format!(
            "Explain this Smeltd ETL error concisely and list 2-3 actionable fixes as JSON \
             {{\"explanation\": \"...\", \"suggested_fixes\": [\"...\"]}}.\n\
             Error: {}\nContext: {:?}\n\n{docs}",
            req.error, req.context
        );
        let messages = vec![
            json!({ "role": "system", "content": knowledge::system_prompt() }),
            json!({ "role": "user", "content": prompt }),
        ];
        if let Ok(raw) = call_chat_completion(&st, &messages).await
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

    let (explanation, suggested_fixes) = offline::explain_error(&req.error);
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
    if st.config.is_remote_enabled()
        && !req.source_columns.is_empty()
        && !req.target_columns.is_empty()
    {
        let prompt = format!(
            "Map source columns {:?} to target columns {:?}. Return ONLY a JSON array of objects \
             {{\"source\": \"...\", \"target\": \"...\", \"confidence\": 0.0..1.0, \"reason\": \"...\"}}.",
            req.source_columns, req.target_columns
        );
        let messages = vec![
            json!({ "role": "system", "content": knowledge::system_prompt() }),
            json!({ "role": "user", "content": prompt }),
        ];
        if let Ok(raw) = call_chat_completion(&st, &messages).await
            && let Ok(mappings) =
                serde_json::from_str::<Vec<ColumnMapping>>(&strip_code_fences(&raw))
            && !mappings.is_empty()
        {
            return Json(SuggestMappingResponse {
                mappings,
                provider: "llm".to_string(),
            });
        }
    }

    let mappings = offline::suggest_mapping(&req.source_columns, &req.target_columns);
    Json(SuggestMappingResponse {
        mappings,
        provider: "offline".to_string(),
    })
}

/// Calls an OpenAI-compatible `/chat/completions` endpoint with `messages` and
/// returns the assistant message text.
async fn call_chat_completion(st: &AiState, messages: &[Value]) -> Result<String, String> {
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
        "messages": messages,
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
