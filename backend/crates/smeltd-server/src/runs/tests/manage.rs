//! Listing, reading and cancelling runs.

use std::sync::Arc;

use axum::http::{Method, StatusCode};
use serde_json::{Value, json};
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

use super::{Server, inline, pipeline, quiet_pipeline};
use crate::runs::{Outcome, Run, RunState, view};

/// A pipeline that runs until cancelled.
fn endless() -> Value {
    inline(&quiet_pipeline("10000000000000"))
}

/// Starts `body` and returns its id.
async fn started(s: &Server, body: &Value) -> String {
    let (status, b) = s.start(body).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{b}");
    b["run_id"].as_str().expect("id").to_owned()
}

/// `GET /runs/{id}` while running has no steps; once done it has them, the
/// end time and the wall time.
#[tokio::test]
async fn reads_one_run() {
    let s = Server::new("runs-get");
    let id = started(&s, &endless()).await;
    let (status, b) = s
        .call(Method::GET, &format!("/api/v1/runs/{id}"), &Value::Null)
        .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(b["status"], "running");
    assert_eq!(b["steps"], json!([]));
    assert!(
        b.get("finished_at").is_none() && b.get("duration_ms").is_none(),
        "{b}"
    );
    let done = started(&s, &inline(&pipeline("2"))).await;
    s.report(&done).await;
    let (_, b) = s
        .call(Method::GET, &format!("/api/v1/runs/{done}"), &Value::Null)
        .await;
    assert_eq!(b["status"], "succeeded", "{b}");
    assert_eq!(b["steps"][1]["records_in"], 2);
    assert!(
        b["finished_at"].is_string() && b["duration_ms"].is_u64(),
        "{b}"
    );
    assert!(b.get("error").is_none());
    s.runs.stop_all().await;
}

/// Unknown ids are a 404 for read and cancel.
#[tokio::test]
async fn unknown_run_is_404() {
    let s = Server::new("runs-404");
    for (m, uri) in [
        (Method::GET, "/api/v1/runs/nope"),
        (Method::POST, "/api/v1/runs/nope/cancel"),
    ] {
        let (status, b) = s.call(m, uri, &Value::Null).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(b["error"]["code"], "run_not_found");
    }
}

/// Cancel answers at once, the run ends `cancelled`, and cancelling a
/// finished run is a 409.
#[tokio::test]
async fn cancels_a_run() {
    let s = Server::new("runs-cancel");
    let id = started(&s, &endless()).await;
    let uri = format!("/api/v1/runs/{id}/cancel");
    let (status, b) = s.call(Method::POST, &uri, &Value::Null).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{b}");
    assert!(["cancelling", "cancelled"].contains(&b["status"].as_str().expect("s")));
    s.runs.get(&id).expect("run").finished().await;
    let (_, b) = s
        .call(Method::GET, &format!("/api/v1/runs/{id}"), &Value::Null)
        .await;
    assert_eq!(b["status"], "cancelled", "{b}");
    let (status, b) = s.call(Method::POST, &uri, &Value::Null).await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(b["error"]["code"], "run_finished");
}

/// The list is newest first, filters by status and stops at `limit`.
#[tokio::test]
async fn lists_runs() {
    let s = Server::new("runs-list");
    let (_, b) = s.call(Method::GET, "/api/v1/runs", &Value::Null).await;
    assert_eq!(b, json!([]));
    let first = started(&s, &inline(&pipeline("1"))).await;
    s.report(&first).await;
    let second = started(&s, &endless()).await;
    let ids = |b: &Value| -> Vec<String> {
        b.as_array()
            .expect("list")
            .iter()
            .map(|r| r["run_id"].as_str().expect("id").to_owned())
            .collect()
    };
    let (status, b) = s.call(Method::GET, "/api/v1/runs", &Value::Null).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(ids(&b), [second.clone(), first.clone()]);
    assert!(b[0].get("steps").is_none(), "{b}");
    let (_, b) = s
        .call(Method::GET, "/api/v1/runs?status=running", &Value::Null)
        .await;
    assert_eq!(ids(&b), [second]);
    let (_, b) = s
        .call(Method::GET, "/api/v1/runs?limit=1", &Value::Null)
        .await;
    assert_eq!(b.as_array().expect("list").len(), 1);
    let (status, _) = s
        .call(Method::GET, "/api/v1/runs?nope=1", &Value::Null)
        .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    s.runs.stop_all().await;
}

/// A run the engine couldn't run shows status `error` and the reason.
#[test]
fn engine_errors_show_as_error() {
    let run = Run {
        id: "r".into(),
        name: "p".into(),
        kind: "pipeline",
        started_at: "t0".into(),
        waited_ms: std::sync::OnceLock::from(0),
        meta: crate::runs::RunMeta::default(),
        cancel: CancellationToken::new(),
        state: watch::Sender::new(RunState::Done(Arc::new(Outcome {
            finished_at: "t1".into(),
            report: Err("Node \"x\" can't be built.".into()),
        }))),
        live: Arc::default(),
        debug: None,
        worker: std::sync::OnceLock::new(),
    };
    let d = serde_json::to_value(view::detail(&run)).expect("json");
    assert_eq!(d["status"], "error");
    assert_eq!(d["error"], "Node \"x\" can't be built.");
    assert_eq!(d["finished_at"], "t1");
    assert!(d.get("duration_ms").is_none(), "{d}");
}
