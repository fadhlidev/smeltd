//! Filtering and paging the run list, and running a run again.

use std::sync::Arc;

use axum::http::{Method, StatusCode};
use serde_json::{Value, json};

use super::{Server, inline, quiet_pipeline};
use crate::runs::{History, Retention, Runs};

/// A server whose runs are kept in its project's history.
fn stored(name: &str) -> Server {
    let mut s = Server::new(name);
    s.runs =
        Arc::new(Runs::with_history(History::new(&s.dir), Retention::default()).expect("history"));
    s
}

/// Starts `body`, waits for its end and returns its id.
async fn finished(s: &Server, body: &Value) -> String {
    let (status, b) = s.start(body).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{b}");
    let id = b["run_id"].as_str().expect("id").to_owned();
    s.report(&id).await;
    // The history is written right after the state changes.
    for _ in 0..200 {
        let stored = s.runs.history().map(|h| h.detail(&id));
        if stored.is_none_or(|d| d.is_some_and(|d| d["status"] != "running")) {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    id
}

/// Records the `out` step of `id` took in.
async fn records_in(s: &Server, id: &str) -> u64 {
    let report = s.report(id).await;
    report
        .steps
        .iter()
        .find(|st| st.id == "out")
        .expect("out step")
        .records_in
}

/// The ids of a list answer, in order.
fn ids(b: &Value) -> Vec<String> {
    b.as_array()
        .expect("list")
        .iter()
        .map(|r| r["run_id"].as_str().expect("id").to_owned())
        .collect()
}

/// `path`, `schedule` and `before` filter the list; the summary carries
/// the file and schedule, and the detail shows them once.
#[tokio::test]
async fn filters_by_file_schedule_and_page() {
    let s = Server::new("runs-filter");
    s.write("a.pipeline.yaml", &quiet_pipeline("1"));
    s.write("b.pipeline.yaml", &quiet_pipeline("1"));
    let a = finished(&s, &json!({ "path": "a.pipeline.yaml" })).await;
    let b = finished(&s, &json!({ "path": "b.pipeline.yaml" })).await;
    let c = finished(&s, &inline(&quiet_pipeline("1"))).await;

    let (_, all) = s.call(Method::GET, "/api/v1/runs", &Value::Null).await;
    assert_eq!(all[1]["path"], "b.pipeline.yaml", "{all}");
    assert!(all[0].get("path").is_none(), "inline runs have no path");
    let (_, l) = s
        .call(
            Method::GET,
            "/api/v1/runs?path=a.pipeline.yaml",
            &Value::Null,
        )
        .await;
    assert_eq!(ids(&l), std::slice::from_ref(&a));
    let (_, l) = s
        .call(Method::GET, "/api/v1/runs?schedule=nightly", &Value::Null)
        .await;
    assert_eq!(l, json!([]));
    let (_, l) = s
        .call(
            Method::GET,
            &format!("/api/v1/runs?before={c}"),
            &Value::Null,
        )
        .await;
    assert_eq!(ids(&l), [b.clone(), a.clone()]);
    let (_, l) = s
        .call(
            Method::GET,
            &format!("/api/v1/runs?before={b}&limit=5"),
            &Value::Null,
        )
        .await;
    assert_eq!(ids(&l), std::slice::from_ref(&a));
    let (_, l) = s
        .call(
            Method::GET,
            &format!("/api/v1/runs?before={a}"),
            &Value::Null,
        )
        .await;
    assert_eq!(l, json!([]), "nothing older than the first run");

    let (_, d) = s
        .call(Method::GET, &format!("/api/v1/runs/{a}"), &Value::Null)
        .await;
    assert_eq!(d["path"], "a.pipeline.yaml", "{d}");
    assert_eq!(d["params"], json!({}));
    assert!(d.get("rerun_of").is_none() && d.get("schedule").is_none());
}

/// A rerun uses the definition as it ran (not the file as it is now), the
/// same values and environment, and points back at the first run.
#[tokio::test]
async fn reruns_with_what_it_was_asked() {
    let s = stored("runs-rerun");
    s.write("env/dev.yaml", "ROWS: 4\n");
    s.write("a.pipeline.yaml", &quiet_pipeline("'${N}'"));
    let body =
        json!({ "path": "a.pipeline.yaml", "params": { "N": 3 }, "env": "dev", "timeout": "5m" });
    let first = finished(&s, &body).await;
    // The file changes after the run; the rerun keeps the old text.
    s.write("a.pipeline.yaml", &quiet_pipeline("7"));

    let (status, b) = s
        .call(
            Method::POST,
            &format!("/api/v1/runs/{first}/rerun"),
            &Value::Null,
        )
        .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{b}");
    let again = b["run_id"].as_str().expect("id").to_owned();
    assert_ne!(again, first);
    assert_eq!(records_in(&s, &again).await, 3, "ran the stored text");

    let (_, d) = s
        .call(Method::GET, &format!("/api/v1/runs/{again}"), &Value::Null)
        .await;
    assert_eq!(d["rerun_of"], first.as_str(), "{d}");
    assert_eq!(d["path"], "a.pipeline.yaml");
    assert_eq!(d["env"], "dev");
    assert_eq!(d["params"], json!({ "N": 3 }));
    assert_eq!(d["timeout"], "5m");
}

/// Without a history the file is read as it is now; an inline run whose
/// text wasn't kept can't run again (409), and an unknown id is a 404.
#[tokio::test]
async fn rerun_without_history() {
    let s = Server::new("runs-rerun-mem");
    s.write("a.pipeline.yaml", &quiet_pipeline("1"));
    let first = finished(&s, &json!({ "path": "a.pipeline.yaml" })).await;
    s.write("a.pipeline.yaml", &quiet_pipeline("2"));
    let (status, b) = s
        .call(
            Method::POST,
            &format!("/api/v1/runs/{first}/rerun"),
            &Value::Null,
        )
        .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{b}");
    let again = b["run_id"].as_str().expect("id");
    assert_eq!(records_in(&s, again).await, 2, "the file as it is now");

    let inline_run = finished(&s, &inline(&quiet_pipeline("1"))).await;
    let (status, b) = s
        .call(
            Method::POST,
            &format!("/api/v1/runs/{inline_run}/rerun"),
            &Value::Null,
        )
        .await;
    assert_eq!(status, StatusCode::CONFLICT, "{b}");
    assert_eq!(b["error"]["code"], "definition_unavailable");

    let (status, _) = s
        .call(Method::POST, "/api/v1/runs/nope/rerun", &Value::Null)
        .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

/// A rerun is checked like a new run: a file deleted since (with no stored
/// text) is a 404 and starts nothing.
#[tokio::test]
async fn rerun_is_checked_again() {
    let s = Server::new("runs-rerun-gone");
    s.write("a.pipeline.yaml", &quiet_pipeline("1"));
    let first = finished(&s, &json!({ "path": "a.pipeline.yaml" })).await;
    std::fs::remove_file(s.dir.join("a.pipeline.yaml")).expect("rm");
    let (status, b) = s
        .call(
            Method::POST,
            &format!("/api/v1/runs/{first}/rerun"),
            &Value::Null,
        )
        .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{b}");
    assert_eq!(s.runs.list().len(), 1);
}
