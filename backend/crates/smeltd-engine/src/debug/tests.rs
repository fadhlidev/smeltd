//! Tests of [`crate::debug`]: building a debugger, pausing, resuming and
//! cancelling a paused run.

use std::sync::Arc;
use std::time::Duration;

use serde_json::json;
use smeltd_core::Error;
use smeltd_spec::Definition;
use tokio_util::sync::CancellationToken;

use super::{Breakpoint, Debugger};
use crate::registry::{Registry, test_steps};
use crate::report::{RunReport, RunStatus};
use crate::{Ready, RunContext};

/// Three people, one over 100, sent to a node that keeps them.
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

/// Built-in registry plus the fake test nodes.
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

/// A breakpoint on `step` from a JSON condition.
fn point(step: &str, condition: serde_json::Value) -> Breakpoint {
    serde_json::from_value(json!({ "step": step, "condition": condition })).expect("breakpoint")
}

/// `src` made ready to run.
fn ready(src: &str) -> Ready {
    let def = Definition::parse(src).expect("fixture parses");
    Ready::new(&registry(), &def, &quiet()).expect("ready")
}

/// Problem summaries of a failed [`Ready::debugger`].
fn problems(src: &str, points: &[Breakpoint]) -> Vec<(String, String)> {
    match ready(src).debugger(points) {
        Err(Error::InvalidDefinition(d)) => d
            .iter()
            .map(|d| {
                (
                    d.location
                        .path
                        .as_ref()
                        .map(ToString::to_string)
                        .unwrap_or_default(),
                    d.summary.clone(),
                )
            })
            .collect(),
        other => panic!("expected InvalidDefinition, got {other:?}"),
    }
}

/// Runs `src` in the background, pausing at `debug`.
fn spawn(
    src: &'static str,
    debug: &Arc<Debugger>,
    cancel: &CancellationToken,
) -> tokio::task::JoinHandle<RunReport> {
    let (debug, cancel) = (Arc::clone(debug), cancel.clone());
    tokio::spawn(async move {
        let r = registry();
        ready(src)
            .run_debugged(&r, &quiet(), &cancel, &crate::observe::Quiet, Some(&debug))
            .await
            .expect("run")
    })
}

/// Waits until the run pauses and returns where.
async fn paused(debug: &Debugger) -> Arc<super::Pause> {
    let mut rx = debug.subscribe();
    let p = tokio::time::timeout(Duration::from_secs(10), rx.wait_for(Option::is_some))
        .await
        .expect("pauses in time")
        .expect("open");
    p.clone().expect("paused")
}

/// The run stops before sending the matching batch, shows only the
/// matching records, and after a resume delivers every record once.
#[tokio::test]
async fn pauses_on_a_match_and_resumes_without_losing_records() {
    let debug = Arc::new(
        ready(PEOPLE)
            .debugger(&[point(
                "grid",
                json!({ "field": "age", "op": "gt", "value": 100 }),
            )])
            .expect("debugger"),
    );
    let run = spawn(PEOPLE, &debug, &CancellationToken::new());
    let pause = paused(&debug).await;
    assert_eq!(pause.step, "grid");
    assert_eq!(pause.port, None);
    assert_eq!(pause.records.num_rows(), 1);
    assert!(debug.paused().is_some());
    assert!(!run.is_finished());
    assert!(debug.resume());
    let report = run.await.expect("joined");
    assert_eq!(report.status, RunStatus::Succeeded);
    assert_eq!(report.steps[1].records_in, 3);
    assert!(debug.paused().is_none());
    assert!(!debug.resume(), "nothing left to resume");
}

/// Without a matching record the run never pauses.
#[tokio::test]
async fn no_match_never_pauses() {
    let debug = Arc::new(
        ready(PEOPLE)
            .debugger(&[point(
                "grid",
                json!({ "field": "age", "op": "gt", "value": 500 }),
            )])
            .expect("debugger"),
    );
    let rx = debug.subscribe();
    let report = spawn(PEOPLE, &debug, &CancellationToken::new())
        .await
        .expect("joined");
    assert_eq!(report.status, RunStatus::Succeeded);
    assert_eq!(report.steps[1].records_in, 3);
    assert!(!rx.has_changed().expect("open"), "never paused");
}

/// Cancelling a paused run ends it as cancelled and clears the pause.
#[tokio::test]
async fn cancel_ends_a_pause() {
    let debug = Arc::new(
        ready(PEOPLE)
            .debugger(&[point(
                "grid",
                json!({ "field": "name", "op": "eq", "value": "ann" }),
            )])
            .expect("debugger"),
    );
    let cancel = CancellationToken::new();
    let run = spawn(PEOPLE, &debug, &cancel);
    paused(&debug).await;
    cancel.cancel();
    let report = run.await.expect("joined");
    assert_eq!(report.status, RunStatus::Cancelled);
    assert!(debug.paused().is_none());
}

/// A condition naming a field the node doesn't send turns the breakpoint
/// off instead of failing or stopping the run.
#[tokio::test]
async fn missing_field_turns_the_breakpoint_off() {
    let debug = Arc::new(
        ready(PEOPLE)
            .debugger(&[point(
                "grid",
                json!({ "field": "salary", "op": "gt", "value": 1 }),
            )])
            .expect("debugger"),
    );
    let report = spawn(PEOPLE, &debug, &CancellationToken::new())
        .await
        .expect("joined");
    assert_eq!(report.status, RunStatus::Succeeded);
    assert_eq!(report.steps[1].records_in, 3);
}

/// Nodes without a breakpoint get no watchpoint.
#[test]
fn only_watched_nodes_get_a_watchpoint() {
    let debug = Arc::new(
        ready(PEOPLE)
            .debugger(&[point(
                "keep",
                json!({ "field": "age", "op": "gt", "value": 1 }),
            )])
            .expect("debugger"),
    );
    assert!(debug.watchpoint("keep").is_some());
    assert!(debug.watchpoint("grid").is_none());
    assert!(debug.paused().is_none());
}

/// No breakpoints at all is fine.
#[test]
fn empty_list_is_fine() {
    let debug = ready(PEOPLE).debugger(&[]).expect("debugger");
    assert!(debug.points.is_empty());
}

/// Unknown nodes get a suggestion, a second breakpoint on a node and a bad
/// condition are refused, each at its path.
#[test]
fn bad_breakpoints_are_refused_at_their_path() {
    let age = json!({ "field": "age", "op": "gt", "value": 1 });
    let got = problems(
        PEOPLE,
        &[
            point("gird", age.clone()),
            point("grid", age.clone()),
            point("grid", age),
            point("keep", json!({ "field": "age" })),
        ],
    );
    assert_eq!(got.len(), 3, "{got:?}");
    assert_eq!(got[0].0, "breakpoints[0].step");
    assert!(got[0].1.contains("\"gird\""), "{}", got[0].1);
    assert!(got[0].1.contains("grid"), "suggests: {}", got[0].1);
    assert_eq!(got[1].0, "breakpoints[2].step");
    assert!(got[1].1.contains("more than one"), "{}", got[1].1);
    assert!(
        got[2].0.starts_with("breakpoints[3].condition"),
        "{}",
        got[2].0
    );
}

/// Workflows have no records to break on.
#[test]
fn workflows_are_refused() {
    let wf = "apiVersion: smeltd/v1\nkind: Workflow\nname: w\ntasks:\n  - { id: s, type: start }\n";
    let got = problems(wf, &[]);
    assert_eq!(
        got,
        [(
            "breakpoints".to_string(),
            "Breakpoints work on pipelines only.".to_string()
        )]
    );
}
