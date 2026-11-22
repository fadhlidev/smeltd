//! End-to-end tests of the run-wide `timeout`: from the definition or the
//! run context, against pipelines and workflows.

use std::time::Duration;

use super::*;
use crate::registry::test_steps;

/// Built-in registry plus the fake test steps.
fn registry() -> Registry {
    let mut r = Registry::builtin();
    test_steps::register(&mut r);
    test_steps::register_extra(&mut r);
    r
}

/// Run context without process environment variables.
fn quiet() -> RunContext {
    RunContext::new().with_process_env(std::iter::empty::<(String, String)>())
}

/// A pipeline of `limit` generated records with the root lines `head`.
fn pipeline(head: &str, limit: &str) -> Definition {
    Definition::parse(&format!(
        "apiVersion: smeltd/v1\nkind: Pipeline\nname: p\n{head}nodes:\n  - {{ id: gen, type: generate_records, limit: {limit} }}\n  - {{ id: e, type: echo }}\nlinks: [{{ from: gen, to: e }}]\n"
    ))
    .expect("fixture parses")
}

/// Runs `def` with `ctx` and `cancel`, failing the test if it hangs.
async fn go(def: &Definition, ctx: &RunContext, cancel: &CancellationToken) -> RunReport {
    tokio::time::timeout(
        Duration::from_secs(30),
        run_with(&registry(), def, ctx, cancel),
    )
    .await
    .expect("run ends")
    .expect("run")
}

/// The file's `timeout` stops an endless pipeline: every node cancelled,
/// the run `timed_out`.
#[tokio::test]
async fn pipeline_times_out() {
    let def = pipeline("timeout: 50ms\n", "18446744073709551615");
    let r = go(&def, &quiet(), &CancellationToken::new()).await;
    assert_eq!(r.status, RunStatus::TimedOut);
    assert!(
        r.steps.iter().all(|s| s.status == StepStatus::Cancelled),
        "{r:?}"
    );
}

/// A timeout given for the run wins over the file's longer one.
#[tokio::test]
async fn context_timeout_wins() {
    let def = pipeline("timeout: 1h\n", "18446744073709551615");
    let ctx = quiet().with_timeout(Some(Duration::from_millis(50)));
    let r = go(&def, &ctx, &CancellationToken::new()).await;
    assert_eq!(r.status, RunStatus::TimedOut);
}

/// A run that ends in time keeps its status.
#[tokio::test]
async fn quick_run_succeeds() {
    let def = pipeline("timeout: 1h\n", "3");
    let r = go(&def, &quiet(), &CancellationToken::new()).await;
    assert_eq!(r.status, RunStatus::Succeeded);
    assert_eq!(r.steps[1].records_in, 3);
}

/// Stopping the run from outside before the timeout says `cancelled`.
#[tokio::test]
async fn outside_cancel_stays_cancelled() {
    let def = pipeline("timeout: 1h\n", "18446744073709551615");
    let cancel = CancellationToken::new();
    let stopper = cancel.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(20)).await;
        stopper.cancel();
    });
    let r = go(&def, &quiet(), &cancel).await;
    assert_eq!(r.status, RunStatus::Cancelled);
}

/// A workflow's `timeout` stops a long task.
#[tokio::test]
async fn workflow_times_out() {
    let def = Definition::parse(
        "apiVersion: smeltd/v1\nkind: Workflow\nname: w\ntimeout: 100ms\ntasks:\n  - { id: s, type: start }\n  - { id: w, type: wait, seconds: 30 }\nedges: [{ from: s, to: w }]\n",
    )
    .expect("fixture parses");
    let r = go(&def, &quiet(), &CancellationToken::new()).await;
    assert_eq!(r.status, RunStatus::TimedOut);
    assert_eq!(r.steps[1].status, StepStatus::Cancelled, "{r:?}");
}
