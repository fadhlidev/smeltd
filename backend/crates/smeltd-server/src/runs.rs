//! Run execution endpoint. It delegates to [`smeltd_engine::run_with`] so API
//! runs and CLI runs behave identically.

use std::collections::BTreeMap;
use std::sync::Arc;

use axum::extract::{Query, State};
use axum::http::StatusCode;
use axum::routing::post;
use axum::{Json, Router};
use smeltd_engine::secrets::{Secrets, StoreLocation};
use smeltd_engine::{Registry, RunContext, RunReport};
use tokio_util::sync::CancellationToken;

use crate::error::ApiError;
use crate::project::Project;

/// What run handlers share: where secrets are and the project they run in.
#[derive(Debug, Clone)]
pub struct RunsState {
    /// Secret store for `${secret:NAME}`.
    pub secrets: StoreLocation,
    /// Project folder: `${project.dir}`, `env/`, `connections/` and
    /// relative file names in step configs start there.
    pub project: Arc<Project>,
}

/// Checks the YAML body like `/validate` does, runs it, and returns the report.
/// Query parameters are the run's values for `${NAME}` (`?ROWS=10`), like
/// `smeltd run --param`. `${secret:NAME}` reads `SMELTD_SECRET_*` and the
/// store, opened per request so newly stored secrets apply without a
/// restart. The run works in the served project folder. If the client goes
/// away the run's tasks are dropped with the request.
async fn create_run(
    State(state): State<RunsState>,
    Query(params): Query<BTreeMap<String, String>>,
    body: String,
) -> Result<Json<RunReport>, ApiError> {
    let registry = Registry::builtin();
    let def = registry.load(&body)?;
    let store = &state.secrets;
    let secrets = Secrets::for_run(std::env::vars(), store).map_err(|e| ApiError {
        status: StatusCode::INTERNAL_SERVER_ERROR,
        code: "secret_store",
        message: format!("Can't open the secret store {}: {e}", store.file.display()),
        issues: None,
    })?;
    let ctx = RunContext::new()
        .with_params(
            params
                .into_iter()
                .map(|(k, v)| (k, serde_json::Value::String(v))),
        )
        .with_project_dir(&state.project.dir)
        .with_secrets(secrets);
    let cancel = CancellationToken::new();
    let report = smeltd_engine::run_with(&registry, &def, &ctx, &cancel)
        .await
        .map_err(|e| match e {
            smeltd_core::Error::InvalidDefinition(mut ds) => {
                smeltd_spec::source::fill_locations(&body, &mut ds);
                smeltd_core::Error::InvalidDefinition(ds)
            }
            other => other,
        })?;
    Ok(Json(report))
}

/// Routes mounted under `/api/v1`.
pub fn routes(state: RunsState) -> Router {
    Router::new()
        .route("/runs", post(create_run))
        .with_state(state)
}

#[cfg(test)]
mod tests {
    use axum::http::{Method, StatusCode};

    use smeltd_engine::secrets::StoreLocation;

    use crate::test_util::{PIPELINE, call, call_with};

    /// `${secret:NAME}` reads the server's store; values never reach the
    /// response, and a broken store is a 500 naming the file only.
    #[tokio::test]
    async fn reads_secrets() {
        let dir = std::env::temp_dir().join(format!("smeltd-api-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let at = StoreLocation {
            file: dir.join("s.json"),
            key_file: dir.join("k"),
            key: None,
        };
        let mut store = at.open(true).expect("store");
        store.set("PW", "topsecret").expect("set");
        store.save().expect("save");
        let def = |v: &str| {
            format!(
                "apiVersion: smeltd/v1\nkind: Pipeline\nname: p\nnodes:\n  - {{ id: g, type: generate_records, limit: {v} }}\n  - {{ id: l, type: write_to_log }}\nlinks: [{{ from: g, to: l }}]\n"
            )
        };
        let project = || std::sync::Arc::new(crate::Project::open(&dir).expect("project"));
        let app = || crate::router(at.clone(), project());
        let (status, body) = call_with(app(), Method::POST, "/api/v1/runs", &def("1")).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let (status, body) =
            call_with(app(), Method::POST, "/api/v1/runs", &def("'${secret:PW}'")).await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
        assert!(body.to_string().contains("***"), "{body}");
        assert!(!body.to_string().contains("topsecret"), "{body}");
        let broken = StoreLocation {
            key: Some("bad".into()),
            ..at.clone()
        };
        let (status, body) = call_with(
            crate::router(broken, project()),
            Method::POST,
            "/api/v1/runs",
            &def("1"),
        )
        .await;
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(body["error"]["code"], "secret_store");
        assert!(
            body["error"]["message"]
                .as_str()
                .expect("msg")
                .contains("s.json"),
            "{body}"
        );
    }

    /// Runs see the served project folder as `${project.dir}` (without a
    /// project it has no value and the run is refused).
    #[tokio::test]
    async fn runs_in_the_project() {
        let dir = crate::test_util::temp_dir("runs-project");
        let doc = "apiVersion: smeltd/v1\nkind: Pipeline\nname: p\nnodes:\n  - { id: g, type: generate_records, limit: 1, fields: [{ name: d, type: string, value: '${project.dir}' }] }\n  - { id: l, type: write_to_log }\nlinks: [{ from: g, to: l }]\n";
        let (status, body) = call_with(
            crate::test_util::app_in(&dir),
            Method::POST,
            "/api/v1/runs",
            doc,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["status"], "succeeded", "{body}");
    }

    /// A valid pipeline runs and reports `succeeded`.
    #[tokio::test]
    async fn runs_valid_pipeline() {
        let (status, body) = call(Method::POST, "/api/v1/runs", PIPELINE).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["status"], "succeeded");
        assert_eq!(body["kind"], "pipeline");
        assert_eq!(body["steps"][1]["records_in"], 3, "{body}");
    }

    /// Query parameters fill `${NAME}`; a missing required one is a 422 at
    /// its line.
    #[tokio::test]
    async fn query_values_fill_params() {
        let doc = PIPELINE.replace("limit: 3", "limit: '${N}'").replace(
            "nodes:",
            "params:\n  N: { type: integer, required: true }\nnodes:",
        );
        let (status, body) = call(Method::POST, "/api/v1/runs?N=5", &doc).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["steps"][1]["records_in"], 5, "{body}");
        let (status, body) = call(Method::POST, "/api/v1/runs", &doc).await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
        let issue = &body["error"]["issues"][0];
        assert_eq!(issue["location"]["path"], "params.N", "{body}");
        assert!(issue["location"]["line"].is_u64(), "{body}");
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
