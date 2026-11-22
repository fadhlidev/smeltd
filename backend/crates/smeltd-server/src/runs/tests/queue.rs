//! Run queue: a concurrency limit makes extra runs wait, first come first
//! served; a full queue refuses runs; waiting runs can be cancelled.

use std::sync::Arc;

use axum::http::{Method, StatusCode};
use serde_json::{Value, json};

use super::{Server, inline, quiet_pipeline};
use crate::runs::{Limits, RunState, Runs};

/// A server letting `concurrent` runs go at once with `queued` waiting.
fn limited(name: &str, concurrent: usize, queued: usize) -> Server {
    let mut s = Server::new(name);
    s.runs = Arc::new(Runs::default().with_limits(Limits { concurrent, queued }));
    s
}

/// A pipeline that runs until cancelled.
fn endless() -> Value {
    inline(&quiet_pipeline("10000000000000"))
}

/// Starts `body`, expecting a 202 with `status`; returns the id.
async fn accepted(s: &Server, body: &Value, status: &str) -> String {
    let (code, b) = s.start(body).await;
    assert_eq!(code, StatusCode::ACCEPTED, "{b}");
    assert_eq!(b["status"], status, "{b}");
    b["run_id"].as_str().expect("id").to_owned()
}

/// `GET /runs/{id}` status.
async fn status(s: &Server, id: &str) -> String {
    let (_, b) = s
        .call(Method::GET, &format!("/api/v1/runs/{id}"), &Value::Null)
        .await;
    b["status"].as_str().unwrap_or_default().to_owned()
}

/// Cancels `id` and waits until it ended.
async fn stop(s: &Server, id: &str) {
    let (code, b) = s
        .call(
            Method::POST,
            &format!("/api/v1/runs/{id}/cancel"),
            &Value::Null,
        )
        .await;
    assert_eq!(code, StatusCode::ACCEPTED, "{b}");
    s.runs.get(id).expect("run").finished().await;
}

/// With one slot the second run waits, then goes once the first ends; it
/// reports how long it waited. A full queue is a 429.
#[tokio::test]
async fn queues_past_the_limit() {
    let s = limited("queue-limit", 1, 1);
    let first = accepted(&s, &endless(), "running").await;
    let second = accepted(&s, &inline(&quiet_pipeline("5")), "queued").await;
    assert_eq!(status(&s, &second).await, "queued");
    let (_, list) = s
        .call(Method::GET, "/api/v1/runs?status=queued", &Value::Null)
        .await;
    assert_eq!(list.as_array().map(Vec::len), Some(1), "{list}");

    let (code, b) = s.start(&endless()).await;
    assert_eq!(code, StatusCode::TOO_MANY_REQUESTS, "{b}");
    assert_eq!(b["error"]["code"], "queue_full");
    assert!(
        b["error"]["message"]
            .as_str()
            .is_some_and(|m| m.contains("(1 waiting)")),
        "{b}"
    );

    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    stop(&s, &first).await;
    let report = s.report(&second).await;
    assert_eq!(report.steps.len(), 2, "the queued run ran");
    let (_, d) = s
        .call(Method::GET, &format!("/api/v1/runs/{second}"), &Value::Null)
        .await;
    assert_eq!(d["status"], "succeeded");
    assert!(d["queued_ms"].as_u64().is_some_and(|ms| ms >= 10), "{d}");
    let (_, d) = s
        .call(Method::GET, &format!("/api/v1/runs/{first}"), &Value::Null)
        .await;
    assert!(d.get("queued_ms").is_none(), "never waited: {d}");
}

/// Waiting runs go in the order they came.
#[tokio::test]
async fn first_come_first_served() {
    let s = limited("queue-order", 1, 10);
    let first = accepted(&s, &endless(), "running").await;
    let a = accepted(&s, &endless(), "queued").await;
    let b = accepted(&s, &endless(), "queued").await;
    stop(&s, &first).await;
    for _ in 0..200 {
        if status(&s, &a).await == "running" {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    assert_eq!(status(&s, &a).await, "running");
    assert_eq!(status(&s, &b).await, "queued");
    stop(&s, &a).await;
    stop(&s, &b).await;
}

/// Cancelling a waiting run ends it as cancelled without running a step
/// and frees its place in the queue.
#[tokio::test]
async fn cancels_a_waiting_run() {
    let s = limited("queue-cancel", 1, 1);
    let first = accepted(&s, &endless(), "running").await;
    let waiting = accepted(&s, &endless(), "queued").await;
    stop(&s, &waiting).await;
    let (_, d) = s
        .call(
            Method::GET,
            &format!("/api/v1/runs/{waiting}"),
            &Value::Null,
        )
        .await;
    assert_eq!(d["status"], "cancelled", "{d}");
    assert_eq!(d["steps"], json!([]));
    assert!(d.get("queued_ms").is_none());
    let next = accepted(&s, &endless(), "queued").await;
    stop(&s, &first).await;
    stop(&s, &next).await;
}

/// Stopping the server ends waiting runs too.
#[tokio::test]
async fn shutdown_ends_waiting_runs() {
    let s = limited("queue-stop", 1, 5);
    accepted(&s, &endless(), "running").await;
    let waiting = accepted(&s, &endless(), "queued").await;
    let run = s.runs.get(&waiting).expect("run");
    s.runs.stop_all().await;
    let RunState::Done(o) = run.current() else {
        panic!("ended");
    };
    assert!(o.report.as_ref().is_ok_and(|r| r.steps.is_empty()));
}

/// No limit (the default) never queues; a zero queue refuses at once.
#[tokio::test]
async fn limits_edges() {
    let s = Server::new("queue-none");
    let a = accepted(&s, &endless(), "running").await;
    let b = accepted(&s, &endless(), "running").await;
    stop(&s, &a).await;
    stop(&s, &b).await;
    assert_eq!(
        Limits::default(),
        Limits {
            concurrent: 0,
            queued: 100
        }
    );

    let s = limited("queue-zero", 1, 0);
    let a = accepted(&s, &endless(), "running").await;
    let (code, b) = s.start(&endless()).await;
    assert_eq!(code, StatusCode::TOO_MANY_REQUESTS);
    assert!(
        b["error"]["message"]
            .as_str()
            .is_some_and(|m| m.starts_with("No run may wait")),
        "{b}"
    );
    stop(&s, &a).await;
    accepted(&s, &endless(), "running").await;
    s.runs.stop_all().await;
}
