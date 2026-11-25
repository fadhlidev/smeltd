//! Tests of the worker routes (auth, errors, long-poll answers) and of a
//! real worker joining a served server over HTTP.

use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use http_body_util::BodyExt;
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;
use tower::ServiceExt;

use super::{WorkerConfig, WorkerToken, work};
use crate::runs::tests::{inline, quiet_pipeline};
use crate::runs::{RunState, Runs};
use crate::test_util::{app_runs, empty_store, temp_dir};

/// A project folder and the runs of its server.
struct Fixture {
    /// Project folder.
    dir: std::path::PathBuf,
    /// Runs of the server.
    runs: Arc<Runs>,
}

/// A fixture whose server takes workers sending `token` (none: none).
fn fixture(name: &str, token: Option<&str>) -> Fixture {
    let token = token.and_then(|t| WorkerToken::new(t.into()));
    Fixture {
        dir: temp_dir(name),
        runs: Arc::new(Runs::default().with_worker_token(token)),
    }
}

impl Fixture {
    /// Sends `method uri` with `body` (null: none) and the bearer `token`.
    async fn call(
        &self,
        method: Method,
        uri: &str,
        token: Option<&str>,
        body: &Value,
    ) -> (StatusCode, Value) {
        let app = app_runs(empty_store(), &self.dir, "git", Arc::clone(&self.runs));
        let mut req = Request::builder().method(method).uri(uri);
        if let Some(t) = token {
            req = req.header("authorization", format!("Bearer {t}"));
        }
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

    /// Joins as `name` with `labels`; the worker id.
    async fn join(&self, name: &str, labels: &[&str]) -> String {
        let body = json!({"name": name, "labels": labels, "version": "t", "slots": 1});
        let (status, v) = self
            .call(Method::POST, "/api/v1/workers", Some("t"), &body)
            .await;
        assert_eq!(status, StatusCode::CREATED, "{v}");
        assert_eq!(v["heartbeat_ms"], 5000);
        v["worker_id"].as_str().expect("id").to_owned()
    }
}

/// Without a token set no worker joins; a wrong or missing token is 401.
#[tokio::test]
async fn auth() {
    let off = fixture("workers_auth_off", None);
    let body = json!({"name": "w"});
    let (status, v) = off
        .call(Method::POST, "/api/v1/workers", Some("t"), &body)
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(v["error"]["code"], "workers_disabled");
    let on = fixture("workers_auth_on", Some("t"));
    for token in [None, Some("x")] {
        let (status, v) = on.call(Method::POST, "/api/v1/workers", token, &body).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED, "{v}");
        assert_eq!(v["error"]["code"], "unauthorized");
    }
    let (status, _) = on
        .call(
            Method::POST,
            "/api/v1/workers/x/heartbeat",
            None,
            &Value::Null,
        )
        .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
}

/// Bad registrations are a 400.
#[tokio::test]
async fn bad_registrations() {
    let f = fixture("workers_bad", Some("t"));
    for body in [
        json!({"name": " "}),
        json!({"name": "w", "labels": ["-x"]}),
        json!({"name": "w", "zone": 1}),
    ] {
        let (status, v) = f
            .call(Method::POST, "/api/v1/workers", Some("t"), &body)
            .await;
        assert_eq!(status.as_u16() / 100, 4, "{body}: {v}");
        assert_ne!(status, StatusCode::CREATED);
    }
}

/// Join, list, heartbeat, claim (204 then a job), events, finish, leave;
/// unknown ids are 404 and runs not held are 409.
#[tokio::test]
async fn route_flow() {
    let f = fixture("workers_flow", Some("t"));
    let w = f.join("w1", &["a"]).await;
    let (status, list) = f
        .call(Method::GET, "/api/v1/workers", None, &Value::Null)
        .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(list[0]["name"], "w1");
    let beat = format!("/api/v1/workers/{w}/heartbeat");
    let (status, v) = f.call(Method::POST, &beat, Some("t"), &Value::Null).await;
    assert_eq!((status, v), (StatusCode::OK, json!({"cancel": []})));
    let claim = format!("/api/v1/workers/{w}/claim?wait_ms=10");
    let (status, _) = f.call(Method::POST, &claim, Some("t"), &Value::Null).await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    let mut body = inline(&quiet_pipeline("3"));
    body["labels"] = json!(["a"]);
    let (_, started) = f.call(Method::POST, "/api/v1/runs", None, &body).await;
    let id = started["run_id"].as_str().expect("id").to_owned();
    let (status, job) = f.call(Method::POST, &claim, Some("t"), &Value::Null).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(job["run_id"], id.as_str());
    let events = format!("/api/v1/workers/{w}/runs/{id}/events");
    let (status, v) = f.call(Method::POST, &events, Some("t"), &json!([])).await;
    assert_eq!((status, v), (StatusCode::OK, json!({"cancel": false})));
    let finish = format!("/api/v1/workers/{w}/runs/{id}/finish");
    let (status, _) = f
        .call(Method::POST, &finish, Some("t"), &json!({"error": "nope"}))
        .await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    let (status, v) = f
        .call(Method::POST, &finish, Some("t"), &json!({"error": "again"}))
        .await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(v["error"]["code"], "run_not_assigned");
    let (_, run) = f
        .call(
            Method::GET,
            &format!("/api/v1/runs/{id}"),
            None,
            &Value::Null,
        )
        .await;
    assert_eq!(run["worker"], "w1");
    let leave = format!("/api/v1/workers/{w}");
    let (status, _) = f
        .call(Method::DELETE, &leave, Some("t"), &Value::Null)
        .await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    let (status, v) = f.call(Method::POST, &beat, Some("t"), &Value::Null).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(v["error"]["code"], "worker_not_found");
}

/// The reaper drops silent workers and stops with its token.
#[tokio::test]
async fn reaper_stops() {
    let runs = Arc::new(Runs::default());
    let stop = CancellationToken::new();
    let task = super::spawn_reaper(Arc::clone(&runs), stop.clone());
    stop.cancel();
    tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .expect("stops")
        .expect("task");
}

/// A real worker joins a served server over HTTP, runs a labeled run and
/// reports it; a worker the server refuses stops with an error.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn worker_runs_a_labeled_run() {
    let f = fixture("workers_agent", Some("t"));
    let app = app_runs(empty_store(), &f.dir, "git", Arc::clone(&f.runs));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let addr = listener.local_addr().expect("addr");
    let served = tokio::spawn(async move { axum::serve(listener, app).await });
    let cfg = |token: &str| WorkerConfig {
        control_plane: format!("http://{addr}"),
        token: WorkerToken::new(token.into()).expect("token"),
        name: "agent".into(),
        labels: vec!["a".into()],
        slots: 2,
        project: f.dir.clone(),
        secrets: empty_store(),
    };
    let refused = work(cfg("wrong"), CancellationToken::new()).await;
    assert!(
        refused
            .expect_err("refused")
            .to_string()
            .contains("refused this worker")
    );
    let stop = CancellationToken::new();
    let agent = tokio::spawn(work(cfg("t"), stop.clone()));
    let mut body = inline(&quiet_pipeline("5"));
    body["labels"] = json!(["a"]);
    let (status, started) = f.call(Method::POST, "/api/v1/runs", None, &body).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{started}");
    let run = f
        .runs
        .get(started["run_id"].as_str().expect("id"))
        .expect("known");
    let state = tokio::time::timeout(Duration::from_secs(30), run.finished())
        .await
        .expect("ends");
    let RunState::Done(outcome) = state else {
        unreachable!("finished")
    };
    let report = outcome.report.as_ref().expect("a report");
    assert_eq!(report.status, smeltd_engine::RunStatus::Succeeded);
    assert_eq!(run.worker.get().map(String::as_str), Some("agent"));
    stop.cancel();
    tokio::time::timeout(Duration::from_secs(30), agent)
        .await
        .expect("worker stops")
        .expect("task")
        .expect("no error");
    assert!(f.runs.workers().is_empty(), "the worker left");
    served.abort();
}
