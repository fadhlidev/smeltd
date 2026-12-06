//! OpenLineage v2 emitter and run-lineage inspection API (`GET /api/v1/runs/{id}/lineage`).
//!
//! Environment configuration:
//! - `SMELTD_OPENLINEAGE_URL`: base URL of an OpenLineage collector (e.g.
//!   Marquez `http://localhost:5000`); disabled when unset.
//! - `SMELTD_OPENLINEAGE_API_KEY`: optional bearer token.
//! - `SMELTD_OPENLINEAGE_NAMESPACE`: job namespace (default `"smeltd"`).

pub mod model;
#[cfg(test)]
mod tests;

use std::fmt;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use axum::Json;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use smeltd_spec::Definition;
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;

use crate::error::ApiError;
use crate::runs::{Detail, OnFinish, RunsState};
pub use model::{
    LineageDataset, LineageJob, LineageRun, PRODUCER, RUN_EVENT_SCHEMA, RunEvent, build_run_event,
};

/// Environment variable configuring the OpenLineage collector base URL.
pub const OPENLINEAGE_URL_ENV: &str = "SMELTD_OPENLINEAGE_URL";

/// Configuration for [`LineageEmitter`]. `Debug` redacts `api_key`.
#[derive(Clone)]
pub struct LineageConfig {
    /// Base collector URL (no trailing slash); events are posted to `{url}/api/v1/lineage`.
    pub url: String,
    /// Optional Bearer API key.
    pub api_key: Option<String>,
    /// OpenLineage job namespace (default `"smeltd"`).
    pub namespace: String,
}

impl fmt::Debug for LineageConfig {
    /// Masks `api_key`.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LineageConfig")
            .field("url", &self.url)
            .field("api_key", &self.api_key.as_ref().map(|_| "***"))
            .field("namespace", &self.namespace)
            .finish()
    }
}

impl LineageConfig {
    /// Reads OpenLineage settings from environment variables, returning `None`
    /// when `SMELTD_OPENLINEAGE_URL` is unset.
    pub fn from_env() -> Option<Self> {
        let url = env_opt(OPENLINEAGE_URL_ENV)?;
        Some(Self {
            url: url.trim_end_matches('/').to_owned(),
            api_key: env_opt("SMELTD_OPENLINEAGE_API_KEY"),
            namespace: env_opt("SMELTD_OPENLINEAGE_NAMESPACE")
                .unwrap_or_else(|| "smeltd".to_owned()),
        })
    }
}

/// Emits OpenLineage v2 `RunEvent` payloads to a configured collector.
pub struct LineageEmitter {
    /// Collector configuration.
    config: LineageConfig,
    /// Project root used to load pipeline definitions for dataset extraction.
    project_dir: PathBuf,
    /// Reusable async HTTP client.
    http: reqwest::Client,
}

impl fmt::Debug for LineageEmitter {
    /// Delegates to [`LineageConfig`]'s redacted `Debug` impl.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LineageEmitter")
            .field("config", &self.config)
            .field("project_dir", &self.project_dir)
            .finish()
    }
}

impl LineageEmitter {
    /// Creates a new [`LineageEmitter`] for `project_dir`.
    pub fn new(mut config: LineageConfig, project_dir: impl Into<PathBuf>) -> Self {
        config.url = config.url.trim_end_matches('/').to_owned();
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(10))
            .build()
            .unwrap_or_else(|_| reqwest::Client::new());
        Self {
            config,
            project_dir: project_dir.into(),
            http,
        }
    }

    /// Creates a [`LineageEmitter`] from environment variables if configured.
    pub fn from_env(project_dir: impl Into<PathBuf>) -> Option<Arc<Self>> {
        LineageConfig::from_env().map(|c| Arc::new(Self::new(c, project_dir)))
    }

    /// Returns an [`OnFinish`] hook that emits an OpenLineage event for every
    /// finished run in the background.
    pub fn hook(self: &Arc<Self>) -> OnFinish {
        let me = Arc::clone(self);
        Arc::new(move |detail: &Detail| {
            let def = load_definition(&me.project_dir, detail.summary.path.as_deref());
            let event = build_run_event(detail, def.as_ref(), &me.config.namespace);
            let me = Arc::clone(&me);
            let run_id = detail.summary.run_id.clone();
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                handle.spawn(async move {
                    if let Err(e) = me.emit(&event).await {
                        tracing::warn!(run_id = %run_id, error = %e, "OpenLineage emit failed");
                    }
                });
            }
        })
    }

    /// Sends one OpenLineage [`RunEvent`] to `{url}/api/v1/lineage`.
    ///
    /// # Errors
    /// HTTP request fails or collector returns a non-2xx status.
    pub async fn emit(&self, event: &RunEvent) -> Result<(), String> {
        let endpoint = format!("{}/api/v1/lineage", self.config.url);
        let mut req = self.http.post(&endpoint).json(event);
        if let Some(key) = &self.config.api_key {
            req = req.header("Authorization", format!("Bearer {key}"));
        }
        let resp = req
            .send()
            .await
            .map_err(|e| format!("OpenLineage POST {endpoint} failed: {e}"))?;
        if !resp.status().is_success() {
            return Err(format!(
                "OpenLineage POST {endpoint} returned HTTP {}",
                resp.status().as_u16()
            ));
        }
        Ok(())
    }
}

/// `GET /runs/{id}/lineage`: returns the OpenLineage v2 `RunEvent` (datasets
/// and column-level lineage) for run `id`.
#[utoipa::path(get, path = "/runs/{id}/lineage", tag = "runs", operation_id = "get_run_lineage",
    params(("id" = String, Path, description = "Run id.")),
    responses((status = 200, body = RunEvent),
        (status = 404, description = "Run not found.")))]
async fn get_run_lineage(
    State(st): State<RunsState>,
    Path(id): Path<String>,
) -> Result<Json<RunEvent>, ApiError> {
    let Some(run) = st.runs.get(&id) else {
        return Err(ApiError {
            status: StatusCode::NOT_FOUND,
            code: "not_found",
            message: format!("No run with id \"{id}\"."),
            issues: None,
        });
    };
    let detail = crate::runs::detail(&run);
    let def = load_definition(&st.project.dir, detail.summary.path.as_deref());
    let ns = env_opt("SMELTD_OPENLINEAGE_NAMESPACE").unwrap_or_else(|| "smeltd".to_owned());
    Ok(Json(build_run_event(&detail, def.as_ref(), &ns)))
}

/// Lineage inspection route mounted under `/api/v1`.
pub fn routes(state: RunsState) -> OpenApiRouter {
    OpenApiRouter::new()
        .routes(routes!(get_run_lineage))
        .with_state(state)
}

/// Best-effort load of `rel_path` under `project_dir` as a [`Definition`].
fn load_definition(project_dir: &std::path::Path, rel_path: Option<&str>) -> Option<Definition> {
    let rel = rel_path?;
    let text = std::fs::read_to_string(project_dir.join(rel)).ok()?;
    Definition::parse(&text).ok()
}

/// Reads an optional non-empty env var.
fn env_opt(key: &str) -> Option<String> {
    std::env::var(key)
        .ok()
        .map(|v| v.trim().to_owned())
        .filter(|v| !v.is_empty())
}
