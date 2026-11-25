//! Tests of runs on workers at the registry: joining, label routing,
//! slots, claims, relayed events, reports, cancels and dropped workers.

use std::sync::Arc;
use std::time::Duration;

use serde_json::json;

use crate::runs::tests::{Server, inline, quiet_pipeline};
use crate::runs::{RunState, Runs, TokenProblem};
use crate::test_util::{empty_store, temp_dir};
use crate::workers::{Finish, Registration, WorkerToken};

/// A server whose workers send the token `t`.
fn server(name: &str) -> Server {
    let token = WorkerToken::new("t".into());
    Server {
        dir: temp_dir(name),
        runs: Arc::new(Runs::default().with_worker_token(token)),
        store: empty_store(),
    }
}

/// A worker named `name` with `labels` and `slots`.
fn worker(name: &str, labels: &[&str], slots: usize) -> Registration {
    Registration {
        name: name.into(),
        labels: labels.iter().map(|l| (*l).to_owned()).collect(),
        version: "test".into(),
        slots,
    }
}

/// Starts a run of a quiet pipeline with `labels`; its id.
async fn start(s: &Server, labels: &[&str]) -> String {
    let mut body = inline(&quiet_pipeline("3"));
    body["labels"] = json!(labels);
    let (status, started) = s.start(&body).await;
    assert_eq!(status.as_u16(), 202, "{started}");
    started["run_id"].as_str().expect("run_id").to_owned()
}

/// The error a finished run ended with.
async fn error_of(s: &Server, id: &str) -> String {
    match s.runs.get(id).expect("known").finished().await {
        RunState::Done(o) => o.report.clone().expect_err("an error"),
        RunState::Running => unreachable!("finished"),
    }
}

/// The token check: none set, wrong, missing, right; `Debug` hides it.
#[test]
fn token_check() {
    let none = Runs::default();
    assert_eq!(
        none.check_worker_token(Some("t")),
        Err(TokenProblem::NoneSet)
    );
    let runs = Runs::default().with_worker_token(WorkerToken::new("t".into()));
    assert_eq!(runs.check_worker_token(Some("u")), Err(TokenProblem::Wrong));
    assert_eq!(runs.check_worker_token(Some("")), Err(TokenProblem::Wrong));
    assert_eq!(runs.check_worker_token(None), Err(TokenProblem::Wrong));
    assert_eq!(runs.check_worker_token(Some("t")), Ok(()));
    assert!(WorkerToken::new(String::new()).is_none());
    let shown = format!("{:?}", WorkerToken::new("s3cret".into()));
    assert!(!shown.contains("s3cret"), "{shown}");
}

/// A labeled run waits as queued and goes only to a worker with all its
/// labels; the worker's name lands on the run.
#[tokio::test]
async fn label_routing() {
    let s = server("remote_routing");
    let id = start(&s, &["gpu", "eu"]).await;
    let run = s.runs.get(&id).expect("known");
    assert!(s.runs.waits_for_worker(&run));
    let cpu = s.runs.register(worker("cpu", &["eu"], 1)).worker_id;
    let gpu = s
        .runs
        .register(worker("gpu", &["eu", "gpu", "x"], 1))
        .worker_id;
    assert!(
        s.runs
            .claim(&cpu, Duration::ZERO)
            .await
            .expect("known")
            .is_none()
    );
    let job = s
        .runs
        .claim(&gpu, Duration::ZERO)
        .await
        .expect("known")
        .expect("job");
    assert_eq!(job.run_id, id);
    assert!(job.src.contains("generate_records"));
    assert_eq!(job.meta.labels, ["gpu", "eu"]);
    assert!(!s.runs.waits_for_worker(&run));
    assert_eq!(run.worker.get().map(String::as_str), Some("gpu"));
    let views = s.runs.workers();
    assert_eq!(views.len(), 2);
    assert_eq!(views[1].name, "gpu");
    assert_eq!(views[1].running, [id]);
}

/// A claim waits for a run that comes later; one with no run ends empty.
#[tokio::test]
async fn claim_waits() {
    let s = server("remote_claim_waits");
    let w = s.runs.register(worker("w", &["a"], 1)).worker_id;
    let empty = s.runs.claim(&w, Duration::from_millis(20)).await;
    assert!(empty.expect("known").is_none());
    let runs = Arc::clone(&s.runs);
    let wid = w.clone();
    let waiting = tokio::spawn(async move { runs.claim(&wid, Duration::from_secs(5)).await });
    tokio::time::sleep(Duration::from_millis(50)).await;
    let id = start(&s, &["a"]).await;
    let job = waiting.await.expect("task").expect("known").expect("job");
    assert_eq!(job.run_id, id);
}

/// Closing claims ends a waiting one at once, and later ones don't wait.
#[tokio::test]
async fn close_claims_ends_waiting() {
    let s = server("remote_close_claims");
    let w = s.runs.register(worker("w", &["a"], 1)).worker_id;
    let runs = Arc::clone(&s.runs);
    let wid = w.clone();
    let waiting = tokio::spawn(async move { runs.claim(&wid, Duration::from_secs(60)).await });
    tokio::time::sleep(Duration::from_millis(50)).await;
    s.runs.close_claims();
    let ended = tokio::time::timeout(Duration::from_secs(5), waiting).await;
    assert!(
        ended
            .expect("ends at once")
            .expect("task")
            .expect("known")
            .is_none()
    );
    let later = tokio::time::timeout(
        Duration::from_secs(5),
        s.runs.claim(&w, Duration::from_secs(60)),
    )
    .await;
    assert!(later.expect("no wait").expect("known").is_none());
}

/// A worker leaving ends its own waiting claim at once as unknown, so the
/// call it left behind doesn't hold the worker process for the full wait.
#[tokio::test]
async fn leaving_ends_own_claim() {
    let s = server("remote_leave_claim");
    let w = s.runs.register(worker("w", &["a"], 1)).worker_id;
    let runs = Arc::clone(&s.runs);
    let wid = w.clone();
    let waiting = tokio::spawn(async move { runs.claim(&wid, Duration::from_secs(60)).await });
    tokio::time::sleep(Duration::from_millis(50)).await;
    s.runs.deregister(&w).expect("known");
    let ended = tokio::time::timeout(Duration::from_secs(5), waiting).await;
    assert!(ended.expect("ends at once").expect("task").is_err());
}

/// A worker takes no more runs than its slots at once.
#[tokio::test]
async fn slots_limit_claims() {
    let s = server("remote_slots");
    let a = start(&s, &["a"]).await;
    let b = start(&s, &["a"]).await;
    let w = s.runs.register(worker("w", &["a"], 1)).worker_id;
    let first = s
        .runs
        .claim(&w, Duration::ZERO)
        .await
        .expect("known")
        .expect("job");
    assert_eq!(first.run_id, a);
    assert!(
        s.runs
            .claim(&w, Duration::ZERO)
            .await
            .expect("known")
            .is_none()
    );
    let failed = Finish {
        report: None,
        error: Some("boom".into()),
    };
    s.runs.finish_remote(&w, &a, failed).expect("held");
    assert_eq!(error_of(&s, &a).await, "boom");
    let second = s
        .runs
        .claim(&w, Duration::ZERO)
        .await
        .expect("known")
        .expect("job");
    assert_eq!(second.run_id, b);
}

/// Unknown workers and runs a worker doesn't hold are refused.
#[tokio::test]
async fn unknown_and_not_assigned() {
    let s = server("remote_unknown");
    assert!(s.runs.heartbeat("nope").is_err());
    assert!(s.runs.claim("nope", Duration::ZERO).await.is_err());
    assert!(s.runs.deregister("nope").is_err());
    let id = start(&s, &["a"]).await;
    let w = s.runs.register(worker("w", &["a"], 1)).worker_id;
    let other = s.runs.register(worker("o", &["a"], 1)).worker_id;
    assert!(s.runs.relay(&w, &id, &[]).is_err(), "not claimed yet");
    s.runs
        .claim(&w, Duration::ZERO)
        .await
        .expect("known")
        .expect("job");
    assert!(s.runs.relay(&other, &id, &[]).is_err());
    assert!(
        s.runs
            .finish_remote(&other, &id, Finish::default())
            .is_err()
    );
}

/// Relayed events reach the run; the report ends it, a late second one
/// is refused, and a finish with neither field is an error.
#[tokio::test]
async fn relay_and_finish() {
    let s = server("remote_finish");
    let id = start(&s, &["a"]).await;
    let w = s.runs.register(worker("w", &["a"], 2)).worker_id;
    s.runs
        .claim(&w, Duration::ZERO)
        .await
        .expect("known")
        .expect("job");
    let step = json!({"type": "step_started", "step": "gen", "at": "2026-01-01T00:00:00Z"});
    let r = s.runs.relay(&w, &id, &[step, json!({"type": "unknown"})]);
    assert!(!r.expect("held").cancel);
    let local = s.run(&inline(&quiet_pipeline("3"))).await;
    let finish = Finish {
        report: Some((*local).clone()),
        error: None,
    };
    s.runs.finish_remote(&w, &id, finish.clone()).expect("held");
    assert_eq!(s.report(&id).await.status, local.status);
    assert!(
        s.runs.finish_remote(&w, &id, finish).is_err(),
        "already ended"
    );
    assert!(s.runs.workers()[0].running.is_empty());
    let empty = start(&s, &["a"]).await;
    s.runs
        .claim(&w, Duration::ZERO)
        .await
        .expect("known")
        .expect("job");
    s.runs
        .finish_remote(&w, &empty, Finish::default())
        .expect("held");
    assert!(error_of(&s, &empty).await.contains("neither a report"));
}

/// Cancelling a held run reaches the worker through its heartbeat and
/// events; cancelling a waiting one ends it at once.
#[tokio::test]
async fn cancels() {
    let s = server("remote_cancels");
    let waiting = start(&s, &["none"]).await;
    let run = s.runs.get(&waiting).expect("known");
    run.cancel.cancel();
    assert!(matches!(run.finished().await, RunState::Done(_)));
    assert!(!s.runs.waits_for_worker(&run));
    let id = start(&s, &["a"]).await;
    let w = s.runs.register(worker("w", &["a"], 1)).worker_id;
    s.runs
        .claim(&w, Duration::ZERO)
        .await
        .expect("known")
        .expect("job");
    assert!(s.runs.heartbeat(&w).expect("known").cancel.is_empty());
    s.runs.get(&id).expect("known").cancel.cancel();
    assert_eq!(
        s.runs.heartbeat(&w).expect("known").cancel,
        std::slice::from_ref(&id)
    );
    assert!(s.runs.relay(&w, &id, &[]).expect("held").cancel);
}

/// A worker that leaves or stops answering is dropped and its runs end
/// as errors naming it.
#[tokio::test]
async fn dropped_workers() {
    let s = server("remote_dropped");
    let a = start(&s, &["a"]).await;
    let b = start(&s, &["b"]).await;
    let wa = s.runs.register(worker("wa", &["a"], 1)).worker_id;
    let wb = s.runs.register(worker("wb", &["b"], 1)).worker_id;
    s.runs
        .claim(&wa, Duration::ZERO)
        .await
        .expect("known")
        .expect("job");
    s.runs
        .claim(&wb, Duration::ZERO)
        .await
        .expect("known")
        .expect("job");
    s.runs.deregister(&wa).expect("known");
    assert!(error_of(&s, &a).await.contains("Worker \"wa\" left"));
    assert!(
        s.runs.reap(Duration::from_secs(60)).is_empty(),
        "still fresh"
    );
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(
        s.runs.reap(Duration::from_millis(10)),
        std::slice::from_ref(&wb)
    );
    assert!(error_of(&s, &b).await.contains("stopped answering"));
    assert!(s.runs.heartbeat(&wb).is_err(), "must join again");
    assert!(s.runs.workers().is_empty());
}
