//! Tests of [`observe`]: what an observer is told during a run.

use std::sync::{Arc, Mutex};

use super::*;
use crate::observe::Observer;
use crate::pipeline::Stats;
use crate::registry::test_steps;

/// Everything an observer was told, as `started <id>` / `finished <id>
/// <status>` lines, plus the counters it got.
#[derive(Default)]
struct Seen {
    /// Lines in call order.
    lines: Mutex<Vec<String>>,
    /// The counters, once given.
    counters: Mutex<Vec<(String, Arc<Stats>)>>,
    /// Problems of finished steps.
    problems: Mutex<Vec<String>>,
}

impl Observer for Seen {
    /// Records the start.
    fn step_started(&self, id: &str) {
        self.lines
            .lock()
            .expect("lock")
            .push(format!("started {id}"));
    }

    /// Records the end and any problem.
    fn step_finished(&self, step: &StepReport) {
        let line = format!("finished {} {}", step.id, step.status.as_str());
        self.lines.lock().expect("lock").push(line);
        if let Some(e) = &step.error {
            self.problems.lock().expect("lock").push(e.summary.clone());
        }
    }

    /// Keeps the counters.
    fn counters(&self, nodes: &[(String, Arc<Stats>)]) {
        *self.counters.lock().expect("lock") = nodes.to_vec();
    }
}

/// Built-in registry plus the fake test nodes.
fn registry() -> Registry {
    let mut r = Registry::builtin();
    test_steps::register(&mut r);
    test_steps::register_extra(&mut r);
    r
}

/// Runs `src` with `ctx`, telling a fresh [`Seen`].
async fn watch(src: &str, ctx: &RunContext) -> (RunReport, Seen) {
    let def = Definition::parse(src).expect("fixture parses");
    let r = registry();
    let seen = Seen::default();
    let ready = Ready::new(&r, &def, ctx).expect("ready");
    let report = ready
        .run_observed(&r, ctx, &CancellationToken::new(), &seen)
        .await
        .expect("run");
    (report, seen)
}

/// Run context without process environment variables.
fn quiet() -> RunContext {
    RunContext::new().with_process_env(std::iter::empty::<(String, String)>())
}

/// Pipeline nodes all start first, each ends once with the same report as
/// the final one, and the counters are the live ones.
#[tokio::test]
async fn pipeline_steps_are_told() {
    let (report, seen) = watch(
        "apiVersion: smeltd/v1\nkind: Pipeline\nname: p\nnodes:\n  - { id: g, type: generate_records, limit: 3, copies: 2 }\n  - { id: l, type: dummy }\nlinks: [{ from: g, to: l }]\n",
        &quiet(),
    )
    .await;
    let lines = seen.lines.lock().expect("lock").clone();
    assert_eq!(&lines[..2], ["started g", "started l"]);
    let mut ends = lines[2..].to_vec();
    ends.sort();
    assert_eq!(ends, ["finished g succeeded", "finished l succeeded"]);
    let counters = seen.counters.lock().expect("lock");
    assert_eq!(counters.len(), 2);
    assert_eq!(counters[1].0, "l");
    assert_eq!(counters[1].1.records_in(), report.steps[1].records_in);
    assert_eq!(report.steps[1].records_in, 6);
}

/// Workflow tasks are told on every firing, in the order they ran, and
/// never-run tasks not at all.
#[tokio::test]
async fn workflow_tasks_are_told() {
    let (_, seen) = watch(
        "apiVersion: smeltd/v1\nkind: Workflow\nname: w\ntasks:\n  - { id: s, type: start }\n  - { id: a, type: success }\n  - { id: b, type: success }\nedges:\n  - { from: s, to: a }\n  - { from: s, to: b, when: on_failure }\n",
        &quiet(),
    )
    .await;
    let lines = seen.lines.lock().expect("lock").clone();
    assert_eq!(
        lines,
        [
            "started s",
            "started a",
            "finished s succeeded",
            "finished a succeeded"
        ]
    );
    assert!(seen.counters.lock().expect("lock").is_empty());
}

/// Problems reach the observer with secret values hidden.
#[tokio::test]
async fn problems_hide_secrets() {
    let ctx = quiet().with_secrets(crate::secrets::Secrets::new(
        [("SMELTD_SECRET_PW".to_owned(), "always".to_owned())],
        None,
    ));
    let (_, seen) = watch(
        "apiVersion: smeltd/v1\nkind: Pipeline\nname: p\nnodes:\n  - { id: g, type: generate_records, limit: 1, fields: [{ name: p, value: '${secret:PW}' }] }\n  - { id: bad, type: fail }\nlinks: [{ from: g, to: bad }]\n",
        &ctx,
    )
    .await;
    assert_eq!(
        *seen.problems.lock().expect("lock"),
        ["This node *** fails."]
    );
}

/// The default methods do nothing, so a partial observer works.
#[tokio::test]
async fn default_observer_methods_do_nothing() {
    /// Implements nothing.
    struct Nothing;
    impl Observer for Nothing {}
    let def = Definition::parse(
        "apiVersion: smeltd/v1\nkind: Pipeline\nname: p\nnodes: [{ id: g, type: generate_records, limit: 1 }]\n",
    )
    .expect("parses");
    let r = registry();
    let ctx = quiet();
    let report = Ready::new(&r, &def, &ctx)
        .expect("ready")
        .run_observed(&r, &ctx, &CancellationToken::new(), &Nothing)
        .await
        .expect("run");
    assert_eq!(report.status, RunStatus::Succeeded);
}
