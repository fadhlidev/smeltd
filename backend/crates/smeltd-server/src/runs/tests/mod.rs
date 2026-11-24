//! Tests of the run routes: requests go through the router in-process and
//! runs are awaited through the shared [`Runs`].

mod debug;
mod events;
mod fields;
mod history;
mod live;
mod manage;
mod preview;
mod queue;
mod rerun;
mod start;

use std::path::{Path, PathBuf};
use std::sync::Arc;

use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use http_body_util::BodyExt;
use serde_json::{Value, json};
use smeltd_engine::RunReport;
use smeltd_engine::secrets::StoreLocation;
use tower::ServiceExt;

use super::{RunState, Runs};
use crate::test_util::{app_runs, empty_store, temp_dir};

/// A served project with its runs.
pub(crate) struct Server {
    /// Project folder.
    pub dir: PathBuf,
    /// Runs the server starts.
    pub runs: Arc<Runs>,
    /// Secret store the server reads.
    pub store: StoreLocation,
}

impl Server {
    /// A server for a fresh empty project named after the test.
    pub fn new(name: &str) -> Self {
        Self::with_store(name, empty_store())
    }

    /// [`Server::new`] reading secrets from `store`.
    pub fn with_store(name: &str, store: StoreLocation) -> Self {
        Self {
            dir: temp_dir(name),
            runs: Arc::default(),
            store,
        }
    }

    /// Writes the project file `path`.
    pub fn write(&self, path: &str, content: &str) {
        let file = self.dir.join(path);
        std::fs::create_dir_all(file.parent().expect("parent")).expect("dirs");
        std::fs::write(file, content).expect("write");
    }

    /// Sends a JSON request (no body when `body` is null); returns status
    /// and JSON body.
    pub async fn call(&self, method: Method, uri: &str, body: &Value) -> (StatusCode, Value) {
        let app = app_runs(self.store.clone(), &self.dir, "git", Arc::clone(&self.runs));
        let mut req = Request::builder().method(method).uri(uri);
        let body = if body.is_null() {
            Body::empty()
        } else {
            req = req.header("content-type", "application/json");
            Body::from(body.to_string())
        };
        let res = app
            .oneshot(req.body(body).expect("request"))
            .await
            .expect("infallible");
        let status = res.status();
        let bytes = res.into_body().collect().await.expect("body").to_bytes();
        (
            status,
            serde_json::from_slice(&bytes).unwrap_or(Value::Null),
        )
    }

    /// `POST /runs` with `body`.
    pub async fn start(&self, body: &Value) -> (StatusCode, Value) {
        self.call(Method::POST, "/api/v1/runs", body).await
    }

    /// Starts `body` (must be accepted) and waits for its report.
    pub async fn run(&self, body: &Value) -> Arc<RunReport> {
        let (status, started) = self.start(body).await;
        assert_eq!(status, StatusCode::ACCEPTED, "{started}");
        self.report(started["run_id"].as_str().expect("run_id"))
            .await
    }

    /// Waits for the run `id` to finish; it must have a report.
    pub async fn report(&self, id: &str) -> Arc<RunReport> {
        let run = self.runs.get(id).expect("run is known");
        match run.finished().await {
            RunState::Done(o) => match &o.report {
                Ok(r) => Arc::new(r.clone()),
                Err(e) => panic!("no report: {e}"),
            },
            RunState::Running => unreachable!("finished"),
        }
    }
}

/// Pipeline generating `limit` records into a log, with extra `fields`.
pub(crate) fn pipeline(limit: &str) -> String {
    format!(
        "apiVersion: smeltd/v1\nkind: Pipeline\nname: p\nnodes:\n  - {{ id: g, type: generate_records, limit: {limit} }}\n  - {{ id: l, type: write_to_log }}\nlinks: [{{ from: g, to: l }}]\n"
    )
}

/// A pipeline of `limit` generated records into a node that drops them.
pub(crate) fn quiet_pipeline(limit: &str) -> String {
    format!(
        "apiVersion: smeltd/v1\nkind: Pipeline\nname: p\nnodes:\n  - {{ id: gen, type: generate_records, limit: {limit} }}\n  - {{ id: out, type: dummy }}\nlinks: [{{ from: gen, to: out }}]\n"
    )
}

/// `{ "definition": src }`.
pub(crate) fn inline(src: &str) -> Value {
    json!({ "definition": src })
}

/// A project file path that exists below `dir`.
pub(crate) fn exists(dir: &Path, path: &str) -> bool {
    dir.join(path).exists()
}

/// The issue list of an error body.
pub(crate) fn issues(body: &Value) -> &Vec<Value> {
    body["error"]["issues"].as_array().expect("issues")
}

/// Request shape problems are a 400 and start nothing.
#[tokio::test]
async fn rejects_bad_requests() {
    let s = Server::new("runs-bad");
    for body in [
        json!({}),
        json!({ "path": "../a.pipeline.yaml", "definition": pipeline("1") }),
    ] {
        let (status, body) = s.start(&body).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    }
    let (_, body) = s.start(&json!({})).await;
    assert_eq!(body["error"]["code"], "invalid_request");
    let (status, _) = s.start(&json!({ "definition": "x", "nope": 1 })).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    let (status, _) = s.call(Method::POST, "/api/v1/runs", &json!("text")).await;
    assert!(status.is_client_error(), "{status}");
    let (status, _) = s.call(Method::POST, "/api/v1/runs", &Value::Null).await;
    assert_eq!(status, StatusCode::UNSUPPORTED_MEDIA_TYPE);
}

/// A missing file or environment is a 404; a file that isn't text is a 400;
/// a path out of the project is refused like in the file API.
#[tokio::test]
async fn missing_inputs() {
    let s = Server::new("runs-missing");
    let (status, body) = s.start(&json!({ "path": "nope.pipeline.yaml" })).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    assert_eq!(body["error"]["code"], "not_found");
    let (status, body) = s
        .start(&json!({ "definition": pipeline("1"), "env": "prod" }))
        .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    assert!(body.to_string().contains("env/prod.yaml"), "{body}");
    std::fs::write(s.dir.join("bin.pipeline.yaml"), [0xff, 0xfe]).expect("w");
    let (status, _) = s.start(&json!({ "path": "bin.pipeline.yaml" })).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let (status, _) = s.start(&json!({ "path": "../x.pipeline.yaml" })).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(!exists(&s.dir, "../x.pipeline.yaml"));
}

/// Invalid files are rejected before running, with every issue listed.
#[tokio::test]
async fn invalid_definition_is_422() {
    let s = Server::new("runs-invalid");
    let (status, body) = s.start(&inline("kind: Pipeline")).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(body["error"]["code"], "invalid_definition");
    assert!(!issues(&body).is_empty());
}

/// A node config problem is caught before running, with its place in the file.
#[tokio::test]
async fn bad_node_config_is_422() {
    let s = Server::new("runs-badcfg");
    let (status, body) = s.start(&inline(&pipeline("lots"))).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    let issue = &issues(&body)[0];
    assert_eq!(issue["location"]["path"], "nodes[0].limit", "{body}");
    assert!(issue["location"]["line"].is_u64(), "{body}");
}

/// Engine rejections (here: zero steps) come back as 422 with the issues.
#[tokio::test]
async fn engine_errors_become_422() {
    let s = Server::new("runs-empty");
    let empty = "apiVersion: smeltd/v1\nkind: Pipeline\nname: e\nnodes: []\n";
    let (status, body) = s.start(&inline(empty)).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    let msg = body["error"]["message"].as_str().unwrap_or_default();
    assert!(msg.starts_with("There is nothing to run"), "{body}");
    assert_eq!(issues(&body)[0]["detail"], "definition has no steps");
}

/// An environment file with problems is a 422 at its line.
#[tokio::test]
async fn bad_environment_is_422() {
    let s = Server::new("runs-badenv");
    s.write("env/dev.yaml", "- not\n- a map\n");
    let (status, body) = s
        .start(&json!({ "definition": pipeline("1"), "env": "dev" }))
        .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    assert!(!issues(&body).is_empty(), "{body}");
}
