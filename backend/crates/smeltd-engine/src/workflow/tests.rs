//! End-to-end tests of the workflow executor through [`crate::run_with`],
//! with built-in and fake tasks.

use std::path::PathBuf;
use std::time::{Duration, Instant};

use smeltd_spec::Definition;
use tokio_util::sync::CancellationToken;

use crate::registry::test_steps;
use crate::{Registry, RunContext, RunReport, RunStatus, StepStatus, run_with};

/// Built-in step types plus the fake ones.
fn registry() -> Registry {
    let mut r = Registry::builtin();
    test_steps::register(&mut r);
    test_steps::register_extra(&mut r);
    r
}

/// Workflow document with the given `tasks:` and `edges:` blocks.
fn workflow(tasks: &str, edges: &str) -> Definition {
    Definition::parse(&format!(
        "apiVersion: smeltd/v1\nkind: Workflow\nname: w\ntasks: {tasks}\nedges: {edges}\n"
    ))
    .expect("workflow parses")
}

/// Run context that ignores the machine's environment.
fn ctx() -> RunContext {
    RunContext::new().with_process_env(std::iter::empty::<(String, String)>())
}

/// Runs `def` with `ctx` and a fresh cancel token.
async fn go_with(def: &Definition, ctx: &RunContext) -> RunReport {
    run_with(&registry(), def, ctx, &CancellationToken::new())
        .await
        .expect("run")
}

/// Runs `def` with [`ctx`].
async fn go(def: &Definition) -> RunReport {
    go_with(def, &ctx()).await
}

/// `(id, status, runs)` of every step, in file order.
fn steps(r: &RunReport) -> Vec<(&str, StepStatus, Option<u32>)> {
    r.steps
        .iter()
        .map(|s| (s.id.as_str(), s.status, s.runs))
        .collect()
}

/// Fresh folder for files a test writes.
fn temp_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("smeltd-wf-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("dir");
    dir
}

use StepStatus::{Cancelled, Failed, Skipped, Succeeded};

/// From the start task, success edges fire and failure edges don't; tasks
/// nothing reached are skipped.
#[tokio::test]
async fn follows_success_edges() {
    let def = workflow(
        "[{ id: s, type: start }, { id: a, type: wait, seconds: 0 },
          { id: ok, type: success }, { id: no, type: abort }]",
        "[{ from: s, to: a }, { from: a, to: ok, when: on_success },
          { from: a, to: no, when: on_failure }]",
    );
    let r = go(&def).await;
    assert_eq!((r.status, r.kind), (RunStatus::Succeeded, "workflow"));
    assert_eq!(
        steps(&r),
        [
            ("s", Succeeded, Some(1)),
            ("a", Succeeded, Some(1)),
            ("ok", Succeeded, Some(1)),
            ("no", Skipped, Some(0)),
        ]
    );
    assert!(r.first_error().is_none());
}

/// A failure handled by a failure edge doesn't fail the run; the failed
/// task still reports its problem.
#[tokio::test]
async fn failure_edges_handle_failures() {
    let def = workflow(
        "[{ id: s, type: start }, { id: x, type: countdown, from: 0 },
          { id: ok, type: success }, { id: no, type: wait, seconds: 0 }]",
        "[{ from: s, to: x }, { from: x, to: ok, when: on_failure },
          { from: x, to: no, when: on_success }]",
    );
    let r = go(&def).await;
    assert_eq!(r.status, RunStatus::Succeeded);
    assert_eq!(
        steps(&r),
        [
            ("s", Succeeded, Some(1)),
            ("x", Failed, Some(1)),
            ("ok", Succeeded, Some(1)),
            ("no", Skipped, Some(0)),
        ]
    );
    let e = r.steps[1].error.as_ref().expect("error");
    assert_eq!(e.summary, "Countdown reached zero.");
    assert_eq!(e.location.step.as_deref(), Some("x"));
}

/// `abort` ends the workflow: even its failure edges don't fire, and running
/// branches are cancelled.
#[tokio::test]
async fn abort_stops_everything() {
    let def = workflow(
        "[{ id: s, type: start }, { id: x, type: abort, message: stop },
          { id: h, type: success }, { id: w, type: wait, seconds: 30 }]",
        "[{ from: s, to: x }, { from: s, to: w }, { from: x, to: h, when: on_failure }]",
    );
    let started = Instant::now();
    let r = go(&def).await;
    assert!(started.elapsed() < Duration::from_secs(5));
    assert_eq!(r.status, RunStatus::Failed);
    assert_eq!(
        steps(&r),
        [
            ("s", Succeeded, Some(1)),
            ("x", Failed, Some(1)),
            ("h", Skipped, Some(0)),
            ("w", Cancelled, Some(1)),
        ]
    );
    assert_eq!(r.first_error().expect("error").summary, "stop");
}

/// A failed task with no edge to follow fails the run; `abort` without a
/// message says the workflow was stopped.
#[tokio::test]
async fn unhandled_failure_fails_the_run() {
    let def = workflow(
        "[{ id: s, type: start }, { id: x, type: abort }, { id: y, type: success }]",
        "[{ from: s, to: x }, { from: x, to: y, when: on_success }]",
    );
    let r = go(&def).await;
    assert_eq!(r.status, RunStatus::Failed);
    assert_eq!(
        r.first_error().expect("error").summary,
        "The workflow was stopped by this task."
    );
    assert_eq!(r.steps[2].status, Skipped);
}

/// `always` edges fire after a failure too.
#[tokio::test]
async fn always_edges_fire_either_way() {
    let def = workflow(
        "[{ id: s, type: start }, { id: x, type: countdown, from: 0 }, { id: y, type: success }]",
        "[{ from: s, to: x }, { from: x, to: y }]",
    );
    let r = go(&def).await;
    assert_eq!(r.status, RunStatus::Succeeded);
    assert_eq!(r.steps[2].status, Succeeded);
}

/// Several edges firing at once start their tasks side by side.
#[tokio::test]
async fn forks_run_in_parallel() {
    let def = workflow(
        "[{ id: s, type: start }, { id: a, type: wait, seconds: 0.3 },
          { id: b, type: wait, seconds: 0.3 }]",
        "[{ from: s, to: a }, { from: s, to: b }]",
    );
    let started = Instant::now();
    let r = go(&def).await;
    assert!(
        started.elapsed() < Duration::from_millis(550),
        "{:?}",
        started.elapsed()
    );
    assert_eq!(r.status, RunStatus::Succeeded);
    assert!(r.steps[1].duration_ms >= 300);
}

/// An edge back to an earlier task repeats it until another edge leads out;
/// the report counts every run and keeps the last outcome.
#[tokio::test]
async fn loops_follow_edges_back() {
    let def = workflow(
        "[{ id: s, type: start }, { id: c, type: countdown, from: 3 }, { id: done, type: success }]",
        "[{ from: s, to: c }, { from: c, to: c, when: on_success },
          { from: c, to: done, when: on_failure }]",
    );
    let r = go(&def).await;
    assert_eq!(r.status, RunStatus::Succeeded);
    assert_eq!(steps(&r)[1], ("c", Failed, Some(4)));
    assert_eq!(r.steps[2].status, Succeeded);
}

/// `for_each_record` runs a task once per record of the previous result, one
/// after another, and stops at the first failing run.
#[tokio::test]
async fn runs_once_per_record() {
    let def = workflow(
        "[{ id: s, type: start }, { id: e, type: emit, rows: 5 },
          { id: t, type: wait, seconds: 0, for_each_record: true }]",
        "[{ from: s, to: e }, { from: e, to: t }]",
    );
    let r = go(&def).await;
    assert_eq!(r.status, RunStatus::Succeeded);
    assert_eq!(steps(&r)[2], ("t", Succeeded, Some(5)));
    assert_eq!((r.steps[1].records_out, r.steps[2].records_in), (5, 5));

    let none = workflow(
        "[{ id: s, type: start }, { id: e, type: emit, rows: 0 },
          { id: t, type: wait, seconds: 0, for_each_record: true }]",
        "[{ from: s, to: e }, { from: e, to: t }]",
    );
    assert_eq!(steps(&go(&none).await)[2], ("t", Succeeded, Some(0)));

    let stops = workflow(
        "[{ id: s, type: start }, { id: e, type: emit, rows: 5 },
          { id: c, type: countdown, from: 2, for_each_record: true }]",
        "[{ from: s, to: e }, { from: e, to: c }]",
    );
    let r = go(&stops).await;
    assert_eq!(r.status, RunStatus::Failed);
    assert_eq!(steps(&r)[2], ("c", Failed, Some(3)));
}

/// Cancelling stops running tasks; the run and those tasks say `cancelled`.
#[tokio::test]
async fn cancel_stops_tasks() {
    let def = workflow(
        "[{ id: s, type: start }, { id: w, type: wait, seconds: 30 }, { id: n, type: success }]",
        "[{ from: s, to: w }, { from: w, to: n }]",
    );
    let cancel = CancellationToken::new();
    let later = cancel.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(50)).await;
        later.cancel();
    });
    let started = Instant::now();
    let r = run_with(&registry(), &def, &ctx(), &cancel)
        .await
        .expect("run");
    assert!(started.elapsed() < Duration::from_secs(5));
    assert_eq!(r.status, RunStatus::Cancelled);
    assert_eq!(
        steps(&r),
        [
            ("s", Succeeded, Some(1)),
            ("w", Cancelled, Some(1)),
            ("n", Skipped, Some(0)),
        ]
    );
}

/// `run_pipeline` runs a pipeline file next to the workflow with the same
/// engine; its counters are the records its sources read and its end nodes
/// received.
#[tokio::test]
async fn runs_pipeline_files() {
    let dir = temp_dir("ok");
    std::fs::write(
        dir.join("p.pipeline.yaml"),
        "apiVersion: smeltd/v1\nkind: Pipeline\nname: p\nnodes:\n  - { id: g, type: generate_records, limit: 7 }\n  - { id: m, type: echo }\n  - { id: l, type: write_to_log }\nlinks: [{ from: g, to: m }, { from: m, to: l }]\n",
    )
    .expect("write");
    let def = workflow(
        "[{ id: s, type: start }, { id: p, type: run_pipeline, pipeline: p.pipeline.yaml }]",
        "[{ from: s, to: p }]",
    );
    let r = go_with(&def, &ctx().with_definition_dir(&dir)).await;
    assert_eq!(r.status, RunStatus::Succeeded, "{r:?}");
    let p = &r.steps[1];
    assert_eq!((p.records_in, p.records_out, p.records_error), (7, 7, 0));
    let abs = dir.join("p.pipeline.yaml");
    let def = workflow(
        &format!(
            "[{{ id: s, type: start }}, {{ id: p, type: run_pipeline, pipeline: '{}' }}]",
            abs.display()
        ),
        "[{ from: s, to: p }]",
    );
    assert_eq!(go(&def).await.status, RunStatus::Succeeded);
}

/// A failing pipeline fails its task only: tasks on other branches go on.
#[tokio::test]
async fn pipeline_failures_stay_in_their_task() {
    let dir = temp_dir("bad");
    std::fs::write(
        dir.join("bad.pipeline.yaml"),
        "apiVersion: smeltd/v1\nkind: Pipeline\nname: bad\nnodes:\n  - { id: g, type: generate_records, limit: 1 }\n  - { id: f, type: fail }\nlinks: [{ from: g, to: f }]\n",
    )
    .expect("write");
    let def = workflow(
        "[{ id: s, type: start }, { id: p, type: run_pipeline, pipeline: bad.pipeline.yaml },
          { id: w, type: wait, seconds: 0.2 }]",
        "[{ from: s, to: p }, { from: s, to: w }]",
    );
    let r = go_with(&def, &ctx().with_definition_dir(&dir)).await;
    assert_eq!(r.status, RunStatus::Failed);
    assert_eq!(r.steps[2].status, Succeeded, "sibling branch not cancelled");
    let e = r.steps[1].error.as_ref().expect("error");
    assert_eq!(
        e.summary,
        "Pipeline \"bad.pipeline.yaml\" failed: This node always fails."
    );
    assert_eq!(e.location.step.as_deref(), Some("p"));
}

/// Pipeline files that can't be found, read or run are task failures with
/// a plain message.
#[tokio::test]
async fn reports_unusable_pipeline_files() {
    let dir = temp_dir("unusable");
    std::fs::write(
        dir.join("w.workflow.yaml"),
        "apiVersion: smeltd/v1\nkind: Workflow\nname: x\ntasks: [{ id: s, type: start }]\n",
    )
    .expect("write");
    std::fs::write(
        dir.join("broken.pipeline.yaml"),
        "apiVersion: smeltd/v1\nkind: Pipeline\nname: b\nnodes: [{ id: g, type: generate_records }]\n",
    )
    .expect("write");
    let problem = |file: &str, ctx: RunContext| {
        let def = workflow(
            &format!(
                "[{{ id: s, type: start }}, {{ id: p, type: run_pipeline, pipeline: {file} }}]"
            ),
            "[{ from: s, to: p }]",
        );
        async move {
            let r = go_with(&def, &ctx).await;
            assert_eq!(r.status, RunStatus::Failed);
            r.steps[1].error.clone().expect("error").summary
        }
    };
    let here = || ctx().with_definition_dir(&dir);
    let s = problem("nope.yaml", here()).await;
    assert!(
        s.starts_with("Can't read the pipeline file \"nope.yaml\""),
        "{s}"
    );
    let s = problem("w.workflow.yaml", here()).await;
    assert_eq!(
        s,
        "\"w.workflow.yaml\" is a workflow; run_pipeline only runs pipelines."
    );
    let s = problem("broken.pipeline.yaml", here()).await;
    assert!(
        s.starts_with("Pipeline \"broken.pipeline.yaml\" can't run: Node \"g\""),
        "{s}"
    );
    let s = problem("p.yaml", ctx()).await;
    assert!(s.contains("absolute path"), "{s}");
    let s = problem("p.yaml", ctx().with_project_dir(&dir)).await;
    assert!(
        s.starts_with("Can't read the pipeline file \"p.yaml\""),
        "{s}"
    );
}

/// Every task run logs one `task finished` line inside its `task` span.
#[test]
fn logs_each_task() {
    let def = workflow(
        "[{ id: s, type: start }, { id: x, type: abort, message: boom }]",
        "[{ from: s, to: x }]",
    );
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime");
    let (r, lines) = crate::test_log::capture(tracing::Level::INFO, || {
        rt.block_on(run_with(
            &registry(),
            &def,
            &ctx(),
            &CancellationToken::new(),
        ))
    });
    assert_eq!(r.expect("run").status, RunStatus::Failed);
    let done: Vec<_> = lines
        .iter()
        .filter(|l| l["fields"]["message"] == "task finished")
        .collect();
    assert_eq!(done.len(), 2, "{lines:?}");
    assert_eq!(done[1]["fields"]["step"], "x");
    assert_eq!(done[1]["fields"]["status"], "failed");
    assert_eq!(done[1]["fields"]["problem"], "boom");
    assert_eq!(done[1]["level"], "ERROR");
}

/// Writes `src` as `name` into `dir`.
fn file(dir: &std::path::Path, name: &str, src: &str) {
    std::fs::write(dir.join(name), src).expect("write");
}

/// Pipeline `name` in `dir` with the given nodes and links.
fn pipeline_file(dir: &std::path::Path, name: &str, nodes: &str, links: &str) {
    file(
        dir,
        name,
        &format!(
            "apiVersion: smeltd/v1\nkind: Pipeline\nname: p\nnodes: {nodes}\nlinks: {links}\n"
        ),
    );
}

/// Records a pipeline keeps become its task's result; the next pipeline
/// reads them back, and `for_each_record` runs once per kept record.
#[tokio::test]
async fn pipelines_pass_records_on() {
    let dir = temp_dir("records");
    pipeline_file(
        &dir,
        "make.pipeline.yaml",
        "[{ id: g, type: generate_records, limit: 4 }, { id: k, type: keep }]",
        "[{ from: g, to: k }]",
    );
    pipeline_file(
        &dir,
        "again.pipeline.yaml",
        "[{ id: r, type: recall }, { id: k, type: keep }]",
        "[{ from: r, to: k }]",
    );
    let def = workflow(
        "[{ id: s, type: start }, { id: a, type: run_pipeline, pipeline: make.pipeline.yaml },
          { id: b, type: run_pipeline, pipeline: again.pipeline.yaml },
          { id: t, type: wait, seconds: 0, for_each_record: true }]",
        "[{ from: s, to: a }, { from: a, to: b }, { from: b, to: t }]",
    );
    let r = go_with(&def, &ctx().with_definition_dir(&dir)).await;
    assert_eq!(r.status, RunStatus::Succeeded, "{r:?}");
    assert_eq!(r.steps[2].records_in, 4, "recall read the 4 kept records");
    assert_eq!(steps(&r)[3], ("t", Succeeded, Some(4)));
}

/// With `for_each_record`, each pipeline run sees only its record, and the
/// results of every run are combined for the next task.
#[tokio::test]
async fn per_record_pipeline_runs_combine_results() {
    let dir = temp_dir("each");
    pipeline_file(
        &dir,
        "one.pipeline.yaml",
        "[{ id: r, type: recall }, { id: k, type: keep }, { id: f, type: note_file, path: out.csv }]",
        "[{ from: r, to: k }]",
    );
    let def = workflow(
        "[{ id: s, type: start }, { id: e, type: emit, rows: 3 },
          { id: p, type: run_pipeline, pipeline: one.pipeline.yaml, for_each_record: true },
          { id: t, type: wait, seconds: 0, for_each_record: true },
          { id: c, type: expect_files, count: 3 }]",
        "[{ from: s, to: e }, { from: e, to: p }, { from: p, to: t }, { from: p, to: c }]",
    );
    let r = go_with(&def, &ctx().with_definition_dir(&dir)).await;
    assert_eq!(r.status, RunStatus::Succeeded, "{r:?}");
    assert_eq!(steps(&r)[2], ("p", Succeeded, Some(3)));
    assert_eq!(r.steps[2].records_in, 3, "one record per run");
    assert_eq!(steps(&r)[3], ("t", Succeeded, Some(3)));
    assert_eq!(r.steps[4].status, Succeeded, "files of all 3 runs combined");
}

/// Files a pipeline notes are handed on as written; the file list of the previous task reaches the pipeline too.
#[tokio::test]
async fn pipelines_pass_files_on() {
    let dir = temp_dir("files");
    pipeline_file(
        &dir,
        "note.pipeline.yaml",
        "[{ id: a, type: note_file, path: a.csv }, { id: b, type: note_file, path: b.csv }]",
        "[]",
    );
    pipeline_file(
        &dir,
        "pass.pipeline.yaml",
        "[{ id: f, type: pass_files }]",
        "[]",
    );
    let def = workflow(
        "[{ id: s, type: start }, { id: n, type: run_pipeline, pipeline: note.pipeline.yaml },
          { id: c, type: expect_files, count: 2 },
          { id: p, type: run_pipeline, pipeline: pass.pipeline.yaml },
          { id: d, type: expect_files, count: 2 }, { id: z, type: expect_files, count: 1 }]",
        "[{ from: s, to: n }, { from: n, to: c, when: on_success }, { from: n, to: p },
          { from: p, to: d, when: on_success }, { from: p, to: z, when: on_success }]",
    );
    let r = go_with(&def, &ctx().with_definition_dir(&dir)).await;
    assert_eq!(steps(&r)[2].1, Succeeded);
    assert_eq!(steps(&r)[4].1, Succeeded);
    let e = r.steps[5].error.as_ref().expect("wrong count fails");
    assert_eq!(e.summary, "Expected 1 files, got 2.");
}

/// A value set by one pipeline is read by the pipelines run after it, both
/// as `${...}` in a config and through `get_variables`.
#[tokio::test]
async fn set_variables_reach_later_tasks() {
    let dir = temp_dir("vars");
    std::fs::write(
        dir.join("set.pipeline.yaml"),
        "apiVersion: smeltd/v1\nkind: Pipeline\nname: set\nnodes:\n  - { id: g, type: data_grid, fields: [{ name: n, type: integer }], rows: [[3]] }\n  - { id: s, type: set_variables, variables: [{ field: n, variable: LIMIT }] }\nlinks: [{ from: g, to: s }]\n",
    )
    .expect("write");
    std::fs::write(
        dir.join("use.pipeline.yaml"),
        "apiVersion: smeltd/v1\nkind: Pipeline\nname: use\nnodes:\n  - { id: g, type: generate_records, limit: '${LIMIT}' }\n  - { id: v, type: get_variables, fields: [{ name: l, variable: LIMIT, type: integer }] }\n  - { id: f, type: filter_records, condition: { field: l, op: eq, value: 3 } }\n  - { id: d, type: dummy }\nlinks: [{ from: g, to: v }, { from: v, to: f }, { from: f, to: d, port: \"true\" }]\n",
    )
    .expect("write");
    let def = workflow(
        "[{ id: s, type: start }, { id: a, type: run_pipeline, pipeline: set.pipeline.yaml },
          { id: b, type: run_pipeline, pipeline: use.pipeline.yaml }]",
        "[{ from: s, to: a }, { from: a, to: b }]",
    );
    let r = go_with(&def, &ctx().with_definition_dir(&dir)).await;
    assert_eq!(r.status, RunStatus::Succeeded, "{r:?}");
    let b = &r.steps[2];
    assert_eq!((b.records_in, b.records_out), (3, 3));
}
