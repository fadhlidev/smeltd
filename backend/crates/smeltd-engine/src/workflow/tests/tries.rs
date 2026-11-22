//! Workflow tests of the task keys `timeout` and `retry`.

use super::*;

/// Start task `s` leading into `t: { <task> }`, which leads into `n`
/// (`dummy`) on success and `f` (`dummy`) on failure.
fn around(task: &str) -> Definition {
    workflow(
        &format!(
            "[{{ id: s, type: start }}, {{ id: t, {task} }}, {{ id: n, type: dummy }}, {{ id: f, type: dummy }}]"
        ),
        "[{ from: s, to: t }, { from: t, to: n }, { from: t, to: f, when: on_failure }]",
    )
}

/// `(attempt, wait_ms, summary)` of every retried try of step `i`.
fn retried(r: &RunReport, i: usize) -> Vec<(u32, u64, String)> {
    r.steps[i]
        .retries
        .iter()
        .map(|t| (t.attempt, t.wait_ms, t.error.summary.clone()))
        .collect()
}

/// A failed try runs again after the wait until one succeeds; the run
/// goes on along the success edge and the report lists the failed tries.
#[tokio::test]
async fn retries_until_a_try_succeeds() {
    let r = go(&around(
        "type: flaky, fails: 2, retry: { attempts: 3, delay: 10ms }",
    ))
    .await;
    assert_eq!(r.status, RunStatus::Succeeded, "{r:?}");
    assert_eq!(steps(&r)[1], ("t", Succeeded, Some(1)));
    assert_eq!(
        steps(&r)[2..],
        [("n", Succeeded, Some(1)), ("f", Skipped, Some(0))]
    );
    assert_eq!(
        retried(&r, 1),
        [
            (1, 10, "Flaky try 1 failed.".into()),
            (2, 10, "Flaky try 2 failed.".into())
        ]
    );
    let json = serde_json::to_value(&r.steps[1]).expect("json");
    assert_eq!(json["retries"][0]["attempt"], 1);
    assert!(r.steps[2].retries.is_empty());
    assert!(
        serde_json::to_value(&r.steps[2])
            .expect("json")
            .get("retries")
            .is_none()
    );
}

/// When every try fails, the task fails with the last try's problem and
/// the failure edge fires.
#[tokio::test]
async fn gives_up_after_the_last_attempt() {
    let r = go(&around(
        "type: flaky, fails: 9, retry: { attempts: 3, delay: 1ms, backoff: exponential }",
    ))
    .await;
    assert_eq!(steps(&r)[1], ("t", Failed, Some(1)));
    assert_eq!(steps(&r)[3], ("f", Succeeded, Some(1)));
    let e = r.steps[1].error.as_ref().expect("error");
    assert_eq!(e.summary, "Flaky try 3 failed.");
    assert_eq!(
        retried(&r, 1),
        [
            (1, 1, "Flaky try 1 failed.".into()),
            (2, 2, "Flaky try 2 failed.".into())
        ]
    );
}

/// Without `retry` a failed task is never tried again.
#[tokio::test]
async fn no_retry_without_the_key() {
    let r = go(&around("type: flaky, fails: 1")).await;
    assert_eq!(steps(&r)[1], ("t", Failed, Some(1)));
    assert!(r.steps[1].retries.is_empty());
}

/// A try running past `timeout` is stopped and fails (and is retried like
/// any failure); the run doesn't wait for the task's own end.
#[tokio::test]
async fn timeout_stops_a_try() {
    let started = Instant::now();
    let r = go(&around(
        "type: wait, seconds: 30, timeout: 50ms, retry: { attempts: 2, delay: 0s }",
    ))
    .await;
    assert!(
        started.elapsed() < Duration::from_secs(10),
        "{:?}",
        started.elapsed()
    );
    assert_eq!(steps(&r)[1], ("t", Failed, Some(1)));
    assert_eq!(steps(&r)[3], ("f", Succeeded, Some(1)));
    let want = "This task didn't end within 50ms; it was stopped.";
    assert_eq!(r.steps[1].error.as_ref().expect("error").summary, want);
    assert_eq!(retried(&r, 1), [(1, 0, want.to_owned())]);
    assert!(r.steps[1].retries[0].duration_ms >= 50);
}

/// A try that ends within its timeout succeeds as usual.
#[tokio::test]
async fn fast_tries_ignore_the_timeout() {
    let r = go(&around("type: wait, seconds: 0, timeout: 5s")).await;
    assert_eq!(r.status, RunStatus::Succeeded, "{r:?}");
    assert_eq!(steps(&r)[1], ("t", Succeeded, Some(1)));
}

/// Stopping the run during the wait before a retry ends the task as
/// cancelled at once; it is not tried again.
#[tokio::test]
async fn cancel_cuts_the_wait_short() {
    let cancel = CancellationToken::new();
    let stop = cancel.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(100)).await;
        stop.cancel();
    });
    let started = Instant::now();
    let def = around("type: flaky, fails: 9, retry: { attempts: 5, delay: 1h }");
    let r = run_with(&registry(), &def, &ctx(), &cancel)
        .await
        .expect("run");
    assert!(
        started.elapsed() < Duration::from_secs(10),
        "{:?}",
        started.elapsed()
    );
    assert_eq!(r.status, RunStatus::Cancelled, "{r:?}");
    assert_eq!(steps(&r)[1], ("t", Cancelled, Some(1)));
    assert_eq!(retried(&r, 1).len(), 1);
}

/// With `for_each_record`, every record gets its own tries.
#[tokio::test]
async fn retries_per_record() {
    let def = workflow(
        "[{ id: s, type: start }, { id: e, type: emit, rows: 3 },
          { id: t, type: flaky, fails: 1, for_each_record: true, retry: { attempts: 2, delay: 1ms } }]",
        "[{ from: s, to: e }, { from: e, to: t }]",
    );
    let r = go(&def).await;
    assert_eq!(r.status, RunStatus::Succeeded, "{r:?}");
    assert_eq!(steps(&r)[2], ("t", Succeeded, Some(3)));
    assert_eq!(retried(&r, 2), [(1, 1, "Flaky try 1 failed.".into())]);
    assert_eq!(r.steps[2].records_in, 3);
}
