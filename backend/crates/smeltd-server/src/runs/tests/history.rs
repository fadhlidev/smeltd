//! Run routes with a run history: runs survive a restart, the stored
//! logs and definition can be read back, and retention drops old runs.

use std::sync::Arc;

use axum::http::{Method, StatusCode};
use serde_json::{Value, json};

use super::{Server, inline, quiet_pipeline};
use crate::runs::{Found, History, MEMORY_KEEP, Retention, Runs};

/// A server whose runs are kept in its project's history.
fn stored(name: &str, retention: Retention) -> Server {
    let mut s = Server::new(name);
    s.runs = registry(&s, retention);
    s
}

/// A fresh registry over `s`'s history, as after a server restart.
fn registry(s: &Server, retention: Retention) -> Arc<Runs> {
    Arc::new(Runs::with_history(History::new(&s.dir), retention).expect("history"))
}

/// Runs `body` to the end and returns its id.
async fn finished(s: &Server, body: &Value) -> String {
    let (status, b) = s.start(body).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{b}");
    let id = b["run_id"].as_str().expect("id").to_owned();
    s.runs.get(&id).expect("run").finished().await;
    // The history is written right after the state changes.
    for _ in 0..200 {
        if s.runs
            .history()
            .and_then(|h| h.detail(&id))
            .is_some_and(|d| d["status"] != "running")
        {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    id
}

/// A pipeline that logs one line per record, `n` records.
fn logging(n: u32) -> Value {
    inline(&format!(
        "apiVersion: smeltd/v1\nkind: Pipeline\nname: logs\nnodes:\n  - {{ id: g, type: generate_records, limit: {n} }}\n  - {{ id: l, type: write_to_log }}\nlinks: [{{ from: g, to: l }}]\n"
    ))
}

/// A finished run is still listed and readable after a restart, with what
/// it was asked with, its definition and its logs.
#[tokio::test]
async fn runs_survive_a_restart() {
    super::live::install_log_layer();
    let mut s = stored("hist-restart", Retention::default());
    s.write("p/a.pipeline.yaml", &quiet_pipeline("'${N}'"));
    let body = json!({ "path": "p/a.pipeline.yaml", "params": { "N": 3 } });
    let a = finished(&s, &body).await;
    let b = finished(&s, &logging(2)).await;
    s.runs = registry(&s, Retention::default());
    assert!(s.runs.get(&a).is_none(), "not in memory any more");

    let (status, list) = s.call(Method::GET, "/api/v1/runs", &Value::Null).await;
    assert_eq!(status, StatusCode::OK);
    let ids: Vec<&str> = list
        .as_array()
        .expect("runs")
        .iter()
        .map(|r| r["run_id"].as_str().unwrap_or(""))
        .collect();
    assert_eq!(ids, vec![b.as_str(), a.as_str()], "newest first");

    let (status, d) = s
        .call(Method::GET, &format!("/api/v1/runs/{a}"), &Value::Null)
        .await;
    assert_eq!(status, StatusCode::OK, "{d}");
    assert_eq!(d["status"], "succeeded");
    assert_eq!(d["path"], "p/a.pipeline.yaml");
    assert_eq!(d["params"], json!({ "N": 3 }));
    assert_eq!(d["steps"].as_array().map(Vec::len), Some(2));

    let (status, logs) = s
        .call(Method::GET, &format!("/api/v1/runs/{b}/logs"), &Value::Null)
        .await;
    assert_eq!(status, StatusCode::OK);
    let logs = logs.as_array().expect("lines");
    assert!(
        logs.iter().filter(|l| l["step"] == "l").count() >= 2,
        "{logs:?}"
    );

    let (status, cancel) = s
        .call(
            Method::POST,
            &format!("/api/v1/runs/{a}/cancel"),
            &Value::Null,
        )
        .await;
    assert_eq!(status, StatusCode::CONFLICT, "{cancel}");
}

/// The definition is the text as it ran, even after the file changed.
#[tokio::test]
async fn keeps_the_definition_as_it_ran() {
    let s = stored("hist-def", Retention::default());
    let src = quiet_pipeline("1");
    s.write("a.pipeline.yaml", &src);
    let id = finished(&s, &json!({ "path": "a.pipeline.yaml" })).await;
    s.write("a.pipeline.yaml", &quiet_pipeline("2"));
    let app = crate::test_util::app_runs(s.store.clone(), &s.dir, "git", Arc::clone(&s.runs));
    let req = axum::http::Request::get(format!("/api/v1/runs/{id}/definition"))
        .body(axum::body::Body::empty())
        .expect("request");
    let res = tower::ServiceExt::oneshot(app, req)
        .await
        .expect("infallible");
    assert_eq!(res.status(), StatusCode::OK);
    assert_eq!(res.headers()["content-type"], "application/yaml");
    let bytes = http_body_util::BodyExt::collect(res.into_body())
        .await
        .expect("body")
        .to_bytes();
    assert_eq!(String::from_utf8_lossy(&bytes), src);
}

/// Logs and definition of unknown runs are 404; without a history too.
#[tokio::test]
async fn unknown_or_unstored_runs_are_404() {
    let s = stored("hist-404", Retention::default());
    let id = uuid::Uuid::now_v7();
    for what in ["", "/logs", "/definition"] {
        let (status, b) = s
            .call(
                Method::GET,
                &format!("/api/v1/runs/{id}{what}"),
                &Value::Null,
            )
            .await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{what}: {b}");
        assert_eq!(b["error"]["code"], "run_not_found");
    }
    let plain = Server::new("hist-none");
    let id = finished(&plain, &inline(&quiet_pipeline("1"))).await;
    let (status, _) = plain
        .call(
            Method::GET,
            &format!("/api/v1/runs/{id}/logs"),
            &Value::Null,
        )
        .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert!(!plain.dir.join(crate::runs::history::DIR).exists());
}

/// Retention runs as runs finish: only the newest `keep` stay.
#[tokio::test]
async fn drops_runs_past_retention() {
    let keep = Retention {
        keep: 2,
        max_age_days: 0,
    };
    let s = stored("hist-keep", keep);
    let mut ids = Vec::new();
    for _ in 0..3 {
        ids.push(finished(&s, &inline(&quiet_pipeline("1"))).await);
    }
    let h = s.runs.history().expect("history");
    assert!(h.detail(&ids[0]).is_none(), "oldest deleted");
    assert!(h.detail(&ids[2]).is_some());
    let fresh = registry(&s, keep);
    assert_eq!(fresh.list().len(), 2);
    assert!(fresh.find(&ids[0]).is_none());
    assert!(matches!(fresh.find(&ids[1]), Some(Found::Stored(_))));
    // A tighter limit at start-up applies right away.
    let fresh = registry(
        &s,
        Retention {
            keep: 1,
            max_age_days: 0,
        },
    );
    assert_eq!(fresh.list().len(), 1);
}

/// Only the latest [`MEMORY_KEEP`] finished runs stay in memory; the
/// others are read from the history.
#[tokio::test]
async fn keeps_few_runs_in_memory() {
    let s = stored("hist-mem", Retention::default());
    let mut first = None;
    for _ in 0..=MEMORY_KEEP {
        let id = finished(&s, &inline(&quiet_pipeline("1"))).await;
        first.get_or_insert(id);
    }
    let first = first.expect("one run");
    assert!(s.runs.get(&first).is_none());
    assert!(matches!(s.runs.find(&first), Some(Found::Stored(_))));
    assert_eq!(s.runs.list().len(), MEMORY_KEEP + 1);
}

/// Watching a stored run replays its steps and logs, then `done`.
#[tokio::test]
async fn replays_events_of_stored_runs() {
    super::live::install_log_layer();
    let mut s = stored("hist-ws", Retention::default());
    let id = finished(&s, &logging(1)).await;
    s.runs = registry(&s, Retention::default());
    let events = super::events::events_of(&s, &id).await;
    let types: Vec<&str> = events
        .iter()
        .map(|e| e["type"].as_str().unwrap_or(""))
        .collect();
    assert_eq!(types.first(), Some(&"step_finished"));
    assert!(types.contains(&"log"), "{types:?}");
    assert_eq!(types.last(), Some(&"done"));
    let done = &events[events.len() - 1];
    assert_eq!(done["run_id"], id.as_str());
    assert_eq!(done["status"], "succeeded");
}
