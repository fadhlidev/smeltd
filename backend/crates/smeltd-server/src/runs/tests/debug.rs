//! Breakpoints through the API: a run pauses, shows the matching records,
//! resumes, and refuses breakpoints that can't work.

use std::time::Duration;

use axum::http::{Method, StatusCode};
use serde_json::{Value, json};

use super::{Server, issues};

/// Three people, one over 100, into a node that drops them.
const PEOPLE: &str = "apiVersion: smeltd/v1
kind: Pipeline
name: p
nodes:
  - id: grid
    type: data_grid
    fields: [{ name: name }, { name: age, type: integer }]
    rows: [[ann, 30], [bob, 120], [cy, 40]]
  - { id: keep, type: dummy }
links: [{ from: grid, to: keep }]
";

/// `PEOPLE` with one breakpoint on `grid` for ages over `over`.
fn body(over: i64) -> Value {
    json!({
        "definition": PEOPLE,
        "breakpoints": [{ "step": "grid", "condition": { "field": "age", "op": "gt", "value": over } }],
    })
}

/// `GET /runs/{id}` polled until its status is `want`.
async fn until(s: &Server, id: &str, want: &str) -> Value {
    let uri = format!("/api/v1/runs/{id}");
    for _ in 0..200 {
        let (_, b) = s.call(Method::GET, &uri, &Value::Null).await;
        if b["status"] == want {
            return b;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("run {id} never got {want}");
}

/// A matching record pauses the run: the detail shows where and which
/// records; resume lets it finish with every record delivered.
#[tokio::test]
async fn pauses_shows_records_and_resumes() {
    let s = Server::new("runs-debug");
    let (status, b) = s.start(&body(100)).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{b}");
    let id = b["run_id"].as_str().expect("id").to_owned();
    let d = until(&s, &id, "paused").await;
    assert_eq!(d["paused"]["step"], "grid", "{d}");
    assert_eq!(d["paused"]["matched"], 1);
    assert_eq!(
        d["paused"]["records"],
        json!([{ "name": "bob", "age": 120 }])
    );
    assert_eq!(d["paused"]["columns"][1]["name"], "age");
    assert!(d["paused"].get("port").is_none(), "{d}");
    let run = s.runs.get(&id).expect("live");
    assert_eq!(run.live.paused().expect("kept").step, "grid");
    let resume = format!("/api/v1/runs/{id}/resume");
    let (status, b) = s.call(Method::POST, &resume, &Value::Null).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{b}");
    let report = s.report(&id).await;
    assert_eq!(report.steps[1].records_in, 3);
    assert!(run.live.paused().is_none());
    let (status, b) = s.call(Method::POST, &resume, &Value::Null).await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(b["error"]["code"], "run_not_paused");
}

/// A late watcher of a paused run gets the `paused` event; the resume
/// sends `resumed`.
#[tokio::test]
async fn watchers_see_pause_and_resume() {
    let s = Server::new("runs-debug-watch");
    let (_, b) = s.start(&body(100)).await;
    let id = b["run_id"].as_str().expect("id").to_owned();
    until(&s, &id, "paused").await;
    let run = s.runs.get(&id).expect("live");
    let mut w = run.live.watch();
    let last: Value = serde_json::from_str(w.backlog.last().expect("backlog")).expect("json");
    assert_eq!(last["type"], "paused", "{last}");
    assert_eq!(last["records"][0]["name"], "bob");
    s.call(
        Method::POST,
        &format!("/api/v1/runs/{id}/resume"),
        &Value::Null,
    )
    .await;
    let rx = w.live.as_mut().expect("live");
    let mut kinds = Vec::new();
    while let Ok(t) = rx.recv().await {
        let v: Value = serde_json::from_str(&t).expect("json");
        kinds.push(v["type"].as_str().expect("type").to_owned());
        if v["type"] == "done" {
            break;
        }
    }
    assert!(kinds.contains(&"resumed".to_owned()), "{kinds:?}");
}

/// Cancelling a paused run ends it as cancelled.
#[tokio::test]
async fn cancel_ends_a_paused_run() {
    let s = Server::new("runs-debug-cancel");
    let (_, b) = s.start(&body(100)).await;
    let id = b["run_id"].as_str().expect("id").to_owned();
    until(&s, &id, "paused").await;
    let (status, _) = s
        .call(
            Method::POST,
            &format!("/api/v1/runs/{id}/cancel"),
            &Value::Null,
        )
        .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    let report = s.report(&id).await;
    assert_eq!(report.status.as_str(), "cancelled");
}

/// Resuming a run without breakpoints is a 409, an unknown one a 404.
#[tokio::test]
async fn resume_needs_a_paused_run() {
    let s = Server::new("runs-debug-409");
    let (_, b) = s.start(&body(500)).await;
    let id = b["run_id"].as_str().expect("id").to_owned();
    s.report(&id).await;
    let (status, b) = s
        .call(
            Method::POST,
            &format!("/api/v1/runs/{id}/resume"),
            &Value::Null,
        )
        .await;
    assert_eq!(status, StatusCode::CONFLICT, "{b}");
    let (status, _) = s
        .call(Method::POST, "/api/v1/runs/nope/resume", &Value::Null)
        .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

/// A breakpoint on a missing node is a 422 at its path and starts nothing.
#[tokio::test]
async fn bad_breakpoints_are_a_422() {
    let s = Server::new("runs-debug-422");
    let req = json!({
        "definition": PEOPLE,
        "breakpoints": [{ "step": "gird", "condition": { "field": "age", "op": "gt", "value": 1 } }],
    });
    let (status, b) = s.start(&req).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{b}");
    assert_eq!(
        issues(&b)[0]["location"]["path"],
        "breakpoints[0].step",
        "{b}"
    );
    assert!(s.runs.list().is_empty());
}
