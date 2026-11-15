//! Run execution endpoint. It delegates to [`smeltd_engine::run`] so API runs
//! and CLI runs behave identically.

use axum::routing::post;
use axum::{Json, Router};
use smeltd_engine::{Registry, RunReport};
use tokio_util::sync::CancellationToken;

use crate::error::ApiError;

/// Checks the YAML body like `/validate` does, runs it, and returns the report.
/// If the client goes away the run's tasks are dropped with the request.
async fn create_run(body: String) -> Result<Json<RunReport>, ApiError> {
    let registry = Registry::builtin();
    let def = registry.load(&body)?;
    let cancel = CancellationToken::new();
    Ok(Json(
        smeltd_engine::run_with(&registry, &def, &cancel).await?,
    ))
}

/// Routes mounted under `/api/v1`.
pub fn routes() -> Router {
    Router::new().route("/runs", post(create_run))
}

#[cfg(test)]
mod tests {
    use axum::http::{Method, StatusCode};

    use crate::test_util::{PIPELINE, call};

    /// A valid pipeline runs and reports `succeeded`.
    #[tokio::test]
    async fn runs_valid_pipeline() {
        let (status, body) = call(Method::POST, "/api/v1/runs", PIPELINE).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["status"], "succeeded");
        assert_eq!(body["kind"], "pipeline");
        assert_eq!(body["steps"][1]["records_in"], 3, "{body}");
    }

    /// A node config problem is caught before running, with its place in the file.
    #[tokio::test]
    async fn bad_node_config_is_422() {
        let bad = PIPELINE.replace("limit: 3", "limit: lots");
        let (status, body) = call(Method::POST, "/api/v1/runs", &bad).await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
        let issue = &body["error"]["issues"][0];
        assert_eq!(issue["location"]["path"], "nodes[0].limit", "{body}");
        assert!(issue["location"]["line"].is_u64(), "{body}");
    }

    /// Invalid files are rejected before running, with every issue listed.
    #[tokio::test]
    async fn invalid_definition_is_422() {
        let (status, body) = call(Method::POST, "/api/v1/runs", "kind: Pipeline").await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
        assert_eq!(body["error"]["code"], "invalid_definition");
        assert!(
            body["error"]["issues"]
                .as_array()
                .is_some_and(|a| !a.is_empty())
        );
    }

    /// Engine rejections (here: zero steps) come back as 422 with the issues.
    #[tokio::test]
    async fn engine_errors_become_422() {
        let empty = "apiVersion: smeltd/v1\nkind: Pipeline\nname: e\nnodes: []\n";
        let (status, body) = call(Method::POST, "/api/v1/runs", empty).await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
        assert!(
            body["error"]["message"]
                .as_str()
                .unwrap_or_default()
                .starts_with("There is nothing to run"),
            "{body}"
        );
        assert_eq!(
            body["error"]["issues"][0]["detail"],
            "definition has no steps"
        );
    }
}
