//! Tests of the event state and the log layer, without a socket.

use std::sync::{Arc, Once};

use serde_json::Value;
use smeltd_engine::observe::Observer;
use smeltd_engine::pipeline::Stats;
use smeltd_engine::{StepReport, StepStatus};

use crate::runs::live::{LOG_KEEP, Live, LogLine};
use crate::runs::logs;

/// Installs the run log layer as the process's subscriber, once. It sends
/// only lines of registered runs, so it doesn't disturb other tests.
pub fn install_log_layer() {
    static ONCE: Once = Once::new();
    ONCE.call_once(|| {
        use tracing_subscriber::layer::SubscriberExt;
        let sub = tracing_subscriber::registry()
            .with(tracing_subscriber::filter::LevelFilter::INFO)
            .with(logs::layer());
        let _ = tracing::subscriber::set_global_default(sub);
    });
}

/// Every event text parsed.
fn parsed(texts: &[Arc<str>]) -> Vec<Value> {
    texts
        .iter()
        .map(|t| serde_json::from_str(t).expect("json"))
        .collect()
}

/// A finished step report.
fn step(id: &str) -> StepReport {
    StepReport {
        id: id.into(),
        step_type: "dummy".into(),
        status: StepStatus::Succeeded,
        records_in: 1,
        records_out: 1,
        records_error: 0,
        records_per_sec: 0.0,
        duration_ms: 1,
        runs: None,
        error: None,
        retries: Vec::new(),
        children: None,
    }
}

/// A late watcher gets each step once, at its latest state, then the logs.
#[test]
fn catches_up_late_watchers() {
    let live = Live::default();
    live.step_started("a");
    live.step_started("b");
    live.step_finished(&step("a"));
    live.step_started("a"); // a workflow task firing again
    live.step_finished(&step("c")); // told only of its end
    live.log(&LogLine {
        time: "t".into(),
        level: "INFO",
        step: Some("b".into()),
        message: "hello".into(),
        fields: serde_json::Map::new(),
    });
    let w = live.watch();
    assert!(w.live.is_some());
    let got = parsed(&w.backlog);
    let kinds: Vec<_> = got
        .iter()
        .map(|e| {
            format!(
                "{} {}",
                e["type"],
                e["id"]
                    .as_str()
                    .or(e["step"]["id"].as_str())
                    .or(e["step"].as_str())
                    .unwrap_or("")
            )
        })
        .collect();
    assert_eq!(
        kinds,
        [
            "\"step_started\" a",
            "\"step_started\" b",
            "\"step_finished\" c",
            "\"log\" b"
        ]
    );
    assert_eq!(got[3]["message"], "hello");
    assert!(got[3].get("fields").is_none(), "{}", got[3]);
}

/// Only the latest log lines are kept for late watchers.
#[test]
fn keeps_the_latest_logs() {
    let live = Live::default();
    for i in 0..=LOG_KEEP {
        live.log(&LogLine {
            time: "t".into(),
            level: "DEBUG",
            step: None,
            message: i.to_string(),
            fields: serde_json::Map::new(),
        });
    }
    let got = parsed(&live.watch().backlog);
    assert_eq!(got.len(), LOG_KEEP);
    assert_eq!(got[0]["message"], "1");
}

/// Metrics need counters, report the rate since the last event, and a
/// watcher of a finished run gets `done` last and no live channel.
#[tokio::test]
async fn metrics_then_done() {
    let live = Live::default();
    let w = live.watch();
    let mut rx = w.live.expect("running");
    live.metrics(); // no counters yet: nothing
    let stats = Arc::new(Stats::default());
    live.counters(&[("g".to_owned(), Arc::clone(&stats))]);
    live.metrics();
    let e: Value = serde_json::from_str(&rx.recv().await.expect("event")).expect("json");
    assert_eq!(e["type"], "metrics");
    assert_eq!(e["nodes"][0]["id"], "g");
    assert_eq!(e["nodes"][0]["records_in"], 0);
    assert_eq!(e["nodes"][0]["records_per_sec"], 0.0);
    let detail = crate::runs::view::Detail {
        summary: crate::runs::view::Summary {
            run_id: "r".into(),
            name: "p".into(),
            kind: "pipeline".into(),
            status: "succeeded".into(),
            started_at: "t0".into(),
            queued_ms: None,
            finished_at: Some("t1".into()),
            duration_ms: Some(1),
            path: None,
            schedule: None,
            worker: None,
        },
        asked: crate::runs::view::Asked::default(),
        steps: vec![step("g")],
        error: None,
        paused: None,
    };
    live.finish(&detail);
    let e: Value = serde_json::from_str(&rx.recv().await.expect("event")).expect("json");
    assert_eq!(
        (e["type"].as_str(), e["status"].as_str()),
        (Some("done"), Some("succeeded"))
    );
    let late = live.watch();
    assert!(late.live.is_none());
    let got = parsed(&late.backlog);
    assert_eq!(got.last().expect("done")["type"], "done");
}

/// The layer sends lines inside a registered run's span to it, with the
/// step and fields; other runs' and stray lines go nowhere.
#[test]
fn layer_sends_lines_of_registered_runs() {
    install_log_layer();
    let live = Arc::new(Live::default());
    {
        let _reg = logs::register("run-a", &live);
        tracing::info_span!("run", run_id = "run-a").in_scope(|| {
            tracing::info!("run started");
            tracing::info_span!("node", step = "load").in_scope(|| {
                tracing::warn!(
                    rows = 3_u64,
                    ok = true,
                    ratio = 0.5,
                    delta = -1_i64,
                    name = "x",
                    "batch"
                );
            });
            tracing::debug!("too quiet");
        });
        tracing::info_span!("run", run_id = "run-b").in_scope(|| tracing::info!("other run"));
        tracing::info!("no run");
    }
    tracing::info_span!("run", run_id = "run-a").in_scope(|| tracing::info!("after the run"));
    let got = parsed(&live.watch().backlog);
    assert_eq!(got.len(), 2, "{got:?}");
    assert_eq!(got[0]["message"], "run started");
    assert!(got[0].get("step").is_none());
    assert_eq!(got[1]["level"], "WARN");
    assert_eq!(got[1]["step"], "load");
    let f = &got[1]["fields"];
    assert_eq!(
        (&f["rows"], &f["ok"], &f["ratio"], &f["delta"], &f["name"]),
        (
            &Value::from(3),
            &Value::Bool(true),
            &Value::from(0.5),
            &Value::from(-1),
            &Value::from("x")
        )
    );
    assert!(got[1]["time"].as_str().expect("time").ends_with('Z'));
}
