//! `WS /runs/{id}/events` over a real socket.

use futures_util::StreamExt;
use serde_json::Value;
use tokio_tungstenite::tungstenite::Message;

use super::live::install_log_layer;
use super::{Server, inline, quiet_pipeline};
use crate::test_util::app_runs;

/// Serves `s` on a free local port; returns its `ws://` base.
async fn listen(s: &Server) -> String {
    let app = app_runs(
        s.store.clone(),
        &s.dir,
        "git",
        std::sync::Arc::clone(&s.runs),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let addr = listener.local_addr().expect("addr");
    tokio::spawn(async move { axum::serve(listener, app).await });
    format!("ws://{addr}/api/v1")
}

/// Reads every text message until the server closes; returns them parsed.
async fn all_events(url: &str) -> Vec<Value> {
    let (mut ws, _) = tokio_tungstenite::connect_async(url)
        .await
        .expect("connect");
    let mut got = Vec::new();
    while let Some(msg) = ws.next().await {
        match msg.expect("message") {
            Message::Text(t) => got.push(serde_json::from_str(&t).expect("json")),
            Message::Close(frame) => {
                assert_eq!(frame.expect("frame").reason.as_str(), "run finished");
                break;
            }
            _ => {}
        }
    }
    got
}

/// Every event of run `id` on `s`, read over a real socket.
pub(crate) async fn events_of(s: &Server, id: &str) -> Vec<Value> {
    all_events(&format!("{}/runs/{id}/events", listen(s).await)).await
}

/// A watcher sees every step start and end, the run's log lines and
/// `done` last, which carries the same steps as `GET /runs/{id}`.
#[tokio::test]
async fn streams_a_run() {
    install_log_layer();
    let s = Server::new("runs-ws");
    let base = listen(&s).await;
    let (_, b) = s.start(&inline(&quiet_pipeline("1000000"))).await;
    let id = b["run_id"].as_str().expect("id").to_owned();
    let got = all_events(&format!("{base}/runs/{id}/events")).await;
    let of = |t: &str| got.iter().filter(|e| e["type"] == t).collect::<Vec<_>>();
    let started: Vec<_> = of("step_started").iter().map(|e| e["id"].clone()).collect();
    assert_eq!(started, ["gen", "out"], "{got:?}");
    assert_eq!(of("step_finished").len(), 2);
    let done = got.last().expect("events");
    assert_eq!(done["type"], "done");
    assert_eq!(done["status"], "succeeded");
    assert_eq!(done["steps"][1]["records_in"], 1_000_000);
    let logs = of("log");
    assert!(
        logs.iter().any(|l| l["message"] == "run started"),
        "{logs:?}"
    );
    assert!(
        logs.iter()
            .any(|l| l["message"] == "node finished" && l["fields"]["step"] == "out")
    );
    // A late watcher replays the same story from the backlog.
    let again = all_events(&format!("{base}/runs/{id}/events")).await;
    assert_eq!(again.last(), Some(done));
    assert_eq!(
        again
            .iter()
            .filter(|e| e["type"] == "step_finished")
            .count(),
        2
    );
}

/// A long pipeline sends metrics while it runs, and a cancelled run still
/// ends with `done`.
#[tokio::test]
async fn sends_metrics_until_cancelled() {
    let s = Server::new("runs-ws-metrics");
    let base = listen(&s).await;
    let (_, b) = s.start(&inline(&quiet_pipeline("10000000000000"))).await;
    let id = b["run_id"].as_str().expect("id").to_owned();
    let (mut ws, _) = tokio_tungstenite::connect_async(format!("{base}/runs/{id}/events"))
        .await
        .expect("connect");
    let mut saw_metrics = false;
    while let Some(Ok(msg)) = ws.next().await {
        let Message::Text(t) = msg else { continue };
        let e: Value = serde_json::from_str(&t).expect("json");
        if e["type"] == "metrics" && !saw_metrics {
            saw_metrics = true;
            assert_eq!(e["nodes"][0]["id"], "gen");
            s.runs.get(&id).expect("run").cancel.cancel();
        }
        if e["type"] == "done" {
            assert_eq!(e["status"], "cancelled");
            break;
        }
    }
    assert!(saw_metrics);
}

/// Unknown runs are a 404 before any upgrade.
#[tokio::test]
async fn unknown_run_is_refused() {
    let s = Server::new("runs-ws-404");
    let base = listen(&s).await;
    let err = tokio_tungstenite::connect_async(format!("{base}/runs/nope/events"))
        .await
        .expect_err("refused");
    let tokio_tungstenite::tungstenite::Error::Http(res) = err else {
        panic!("{err}");
    };
    assert_eq!(res.status(), 404);
}

/// A client that leaves early doesn't stop the run.
#[tokio::test]
async fn leaving_keeps_the_run() {
    let s = Server::new("runs-ws-leave");
    let base = listen(&s).await;
    let (_, b) = s.start(&inline(&quiet_pipeline("10000000000000"))).await;
    let id = b["run_id"].as_str().expect("id").to_owned();
    let (mut ws, _) = tokio_tungstenite::connect_async(format!("{base}/runs/{id}/events"))
        .await
        .expect("connect");
    ws.next().await;
    ws.close(None).await.expect("close");
    drop(ws);
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    let run = s.runs.get(&id).expect("run");
    assert!(!run.cancel.is_cancelled());
    s.runs.stop_all().await;
}
