//! Tests of `/metrics` and `/readyz`.

use std::sync::Arc;

use axum::body::Body;
use axum::http::{Request, StatusCode, header};
use http_body_util::BodyExt;
use serde_json::{Value, json};
use tower::ServiceExt;

use super::Metrics;
use crate::runs::tests::{Server, inline, pipeline, quiet_pipeline};
use crate::runs::{Asked, Detail, Runs};
use crate::test_util::app_runs;
use crate::workers::Registration;

/// `GET uri` through the router of `s`: status, content type and body.
async fn get(s: &Server, uri: &str) -> (StatusCode, String, String) {
    let app = app_runs(s.store.clone(), &s.dir, "git", Arc::clone(&s.runs));
    let req = Request::get(uri).body(Body::empty()).expect("request");
    let res = app.oneshot(req).await.expect("infallible");
    let status = res.status();
    let kind = res
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default()
        .to_owned();
    let bytes = res.into_body().collect().await.expect("body").to_bytes();
    (
        status,
        kind,
        String::from_utf8(bytes.to_vec()).expect("utf-8"),
    )
}

/// The value of the sample line starting with `series ` in `text`.
fn sample(text: &str, series: &str) -> Option<f64> {
    text.lines()
        .find_map(|l| l.strip_prefix(series)?.strip_prefix(' '))
        .map(|v| v.parse().expect("number"))
}

/// A finished run's detail from its JSON `summary` and `steps`.
fn detail(summary: Value, steps: Value) -> Detail {
    Detail {
        summary: serde_json::from_value(summary).expect("summary"),
        asked: Asked::default(),
        steps: serde_json::from_value(steps).expect("steps"),
        error: None,
        paused: None,
    }
}

/// A fresh server has its build, zero runs going and no workers.
#[tokio::test]
async fn metrics_when_idle() {
    let s = Server::new("metrics_idle");
    let (status, kind, text) = get(&s, "/metrics").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(kind, "text/plain; version=0.0.4; charset=utf-8");
    let build = format!("smeltd_build_info{{version=\"{}\"}}", smeltd_core::VERSION);
    assert_eq!(sample(&text, &build), Some(1.0), "{text}");
    for status in ["queued", "running", "paused", "cancelling"] {
        let series = format!("smeltd_runs_going{{status=\"{status}\"}}");
        assert_eq!(sample(&text, &series), Some(0.0), "{series}");
    }
    assert_eq!(sample(&text, "smeltd_workers"), Some(0.0));
    assert_eq!(sample(&text, "smeltd_worker_slots"), Some(0.0));
    assert_eq!(sample(&text, "smeltd_worker_runs"), Some(0.0));
    // Families with no sample yet write nothing, not even their HELP.
    assert!(!text.contains("smeltd_runs_finished"), "no run yet: {text}");
    assert!(!text.contains("smeltd_run_duration"), "no run yet: {text}");
}

/// Finished runs count by kind and status, with their duration and the
/// records of each step type; building the router again keeps the counts.
#[tokio::test]
async fn metrics_count_finished_runs() {
    let s = Server::new("metrics_count");
    // The first router hooks the counters; runs before it aren't counted.
    let _ = get(&s, "/metrics").await;
    s.run(&inline(&quiet_pipeline("4"))).await;
    s.run(&inline(&pipeline("2"))).await;
    let (_, _, text) = get(&s, "/metrics").await;
    let ok = "{kind=\"pipeline\",status=\"succeeded\"}";
    assert_eq!(
        sample(&text, &format!("smeltd_runs_finished_total{ok}")),
        Some(2.0),
        "{text}"
    );
    assert_eq!(
        sample(&text, &format!("smeltd_run_duration_seconds_count{ok}")),
        Some(2.0)
    );
    let out = "smeltd_step_records_total{step_type=\"generate_records\",direction=\"out\"}";
    assert_eq!(sample(&text, out), Some(6.0), "{text}");
    let into = "smeltd_step_records_total{step_type=\"dummy\",direction=\"in\"}";
    assert_eq!(sample(&text, into), Some(4.0), "{text}");
    assert!(
        !text.contains("direction=\"error\""),
        "no record failed: {text}"
    );
    assert!(text.contains("# TYPE smeltd_run_duration_seconds histogram"));
}

/// A run that couldn't run counts as `error` and has no duration.
#[test]
fn metrics_count_errors_without_duration() {
    let m = Metrics::default();
    let d = detail(
        json!({
            "run_id": "r", "name": "p", "kind": "workflow", "status": "error",
            "started_at": "2026-01-01T00:00:00.000Z"
        }),
        json!([]),
    );
    m.count(&d);
    let text = m.render(&Runs::default());
    let bad = "{kind=\"workflow\",status=\"error\"}";
    assert_eq!(
        sample(&text, &format!("smeltd_runs_finished_total{bad}")),
        Some(1.0),
        "{text}"
    );
    assert!(
        !text.contains("smeltd_run_duration_seconds_count{"),
        "{text}"
    );
}

/// Records sent to error links count under `direction="error"`.
#[test]
fn metrics_count_error_records() {
    let m = Metrics::default();
    let d = detail(
        json!({
            "run_id": "r", "name": "p", "kind": "pipeline", "status": "failed",
            "started_at": "2026-01-01T00:00:00.000Z", "duration_ms": 1500
        }),
        json!([{
            "id": "c", "type": "calculator", "status": "failed",
            "records_in": 3, "records_out": 1, "records_error": 2,
            "records_per_sec": 0.0, "duration_ms": 1500
        }]),
    );
    m.count(&d);
    let text = m.render(&Runs::default());
    let err = "smeltd_step_records_total{step_type=\"calculator\",direction=\"error\"}";
    assert_eq!(sample(&text, err), Some(2.0), "{text}");
    let sum = "smeltd_run_duration_seconds_sum{kind=\"pipeline\",status=\"failed\"}";
    assert_eq!(sample(&text, sum), Some(1.5), "{text}");
}

/// Gauges follow runs waiting for a worker and the workers joined.
#[tokio::test]
async fn metrics_gauges_follow_runs_and_workers() {
    let mut s = Server::new("metrics_gauges");
    let token = crate::workers::WorkerToken::new("t".into());
    s.runs = Arc::new(Runs::default().with_worker_token(token));
    let mut body = inline(&quiet_pipeline("1"));
    body["labels"] = json!(["gpu"]);
    let (code, _) = s.start(&body).await;
    assert_eq!(code, StatusCode::ACCEPTED);
    s.runs.register(Registration {
        name: "w".into(),
        labels: vec!["cpu".into()],
        version: "test".into(),
        slots: 3,
    });
    let (_, _, text) = get(&s, "/metrics").await;
    assert_eq!(
        sample(&text, "smeltd_runs_going{status=\"queued\"}"),
        Some(1.0),
        "{text}"
    );
    assert_eq!(sample(&text, "smeltd_workers"), Some(1.0));
    assert_eq!(sample(&text, "smeltd_worker_slots"), Some(3.0));
    assert_eq!(sample(&text, "smeltd_worker_runs"), Some(0.0));
    s.runs.stop_all().await;
}

/// `/readyz` is 200 `ready`, then 503 `stopping` once shutdown starts.
#[tokio::test]
async fn readyz_until_stopping() {
    let s = Server::new("readyz_stopping");
    let (status, kind, body) = get(&s, "/readyz").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(kind, "application/json");
    assert_eq!(
        serde_json::from_str::<Value>(&body).expect("json"),
        json!({"status": "ready"})
    );
    s.runs.close_claims();
    let (status, _, body) = get(&s, "/readyz").await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    let body: Value = serde_json::from_str(&body).expect("json");
    assert_eq!(body["status"], "stopping");
}

/// `/readyz` is 503 `unavailable` once the project folder is gone.
#[tokio::test]
async fn readyz_without_project() {
    let s = Server::new("readyz_gone");
    let app = app_runs(s.store.clone(), &s.dir, "git", Arc::clone(&s.runs));
    std::fs::remove_dir_all(&s.dir).expect("remove");
    let req = Request::get("/readyz")
        .body(Body::empty())
        .expect("request");
    let res = app.oneshot(req).await.expect("infallible");
    assert_eq!(res.status(), StatusCode::SERVICE_UNAVAILABLE);
    let bytes = res.into_body().collect().await.expect("body").to_bytes();
    let body: Value = serde_json::from_slice(&bytes).expect("json");
    assert_eq!(body["status"], "unavailable");
    assert_eq!(body["reason"], "the project folder is gone");
}

/// [`Runs::shared`] makes one value per type and hands it out again.
#[test]
fn shared_is_made_once() {
    let runs = Runs::default();
    let a = runs.shared(|_| Arc::new(Metrics::default()));
    let b = runs.shared::<Metrics>(|_| unreachable!("made already"));
    assert!(Arc::ptr_eq(&a, &b));
    let n = runs.shared(|_| Arc::new(7_u8));
    assert_eq!(*n, 7);
}

/// Every hook added hears a finished run, in the order added, so the
/// counters don't replace another feature's hook.
#[tokio::test]
async fn on_finish_calls_every_hook_in_order() {
    let mut s = Server::new("metrics_hooks");
    let heard = Arc::new(std::sync::Mutex::new(Vec::new()));
    let (a, b) = (Arc::clone(&heard), Arc::clone(&heard));
    let runs = Runs::default().with_on_finish(Arc::new(move |_: &Detail| {
        a.lock().expect("lock").push("first");
    }));
    runs.on_finish(Arc::new(move |_: &Detail| {
        b.lock().expect("lock").push("second")
    }));
    s.runs = Arc::new(runs);
    s.run(&inline(&quiet_pipeline("1"))).await;
    assert_eq!(*heard.lock().expect("lock"), ["first", "second"]);
}
