//! Tests of `pipeline_executor` and `workflow_executor`, run end to end
//! through [`crate::run_with`] with real child files.

use std::path::{Path, PathBuf};

use serde_json::json;
use tokio_util::sync::CancellationToken;

use super::*;
use crate::registry::{NodeSpec, Registry, test_steps};
use crate::{RunContext, RunReport, RunStatus};

/// A fresh temp folder for one test.
fn dir(name: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!("smeltd-exec-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).expect("dir");
    d
}

/// Child pipeline that tags every record of its previous result with `TAG`
/// and numbers it from 1 in `seq` (so `seq = 1` counts runs), then hands
/// them back.
fn tagger(d: &Path) {
    std::fs::write(
        d.join("tag.pipeline.yaml"),
        "apiVersion: smeltd/v1\nkind: Pipeline\nname: t\nparams: { TAG: { type: string, default: x } }\nnodes:\n  - { id: r, type: from_result }\n  - { id: c, type: add_constants, fields: [{ name: tag, value: '${TAG}' }] }\n  - { id: q, type: add_sequence, field: seq }\n  - { id: o, type: to_result }\nlinks: [{ from: r, to: c }, { from: c, to: q }, { from: q, to: o }]\n",
    )
    .expect("write");
}

/// Child workflow handing its starting records straight back.
fn passer(d: &Path) {
    std::fs::write(
        d.join("pass.workflow.yaml"),
        "apiVersion: smeltd/v1\nkind: Workflow\nname: w\ntasks:\n  - { id: s, type: start }\n  - { id: ok, type: success }\nedges: [{ from: s, to: ok }]\n",
    )
    .expect("write");
}

/// Runs the parent pipeline YAML (nodes, links) from folder `d`.
async fn run(d: &Path, nodes: &str, links: &str) -> RunReport {
    let mut r = Registry::builtin();
    test_steps::register(&mut r);
    test_steps::register_extra(&mut r);
    let def = smeltd_spec::Definition::parse(&format!(
        "apiVersion: smeltd/v1\nkind: Pipeline\nname: p\nnodes: {nodes}\nlinks: {links}\n"
    ))
    .expect("parses");
    let ctx = RunContext::new()
        .with_process_env(std::iter::empty::<(String, String)>())
        .with_definition_dir(d);
    crate::run_with(&r, &def, &ctx, &CancellationToken::new())
        .await
        .expect("run")
}

/// Source of `n` records with `id` 1.. and `k` cycling a, a, b.
fn source(n: usize) -> String {
    format!(
        "{{ id: g, type: data_grid, fields: [{{ name: id, type: integer }}, {{ name: k }}], rows: [{}] }}",
        (1..=n)
            .map(|i| format!("[{i}, {}]", if i % 3 == 0 { "b" } else { "a" }))
            .collect::<Vec<_>>()
            .join(", ")
    )
}

/// Filter `f` passing the first record of every child run on `true`, to
/// `fk`.
const FIRSTS: &str = "{ id: f, type: filter_records, condition: { field: seq, op: eq, value: 1 } }, { id: fk, type: keep }";

/// One child run per record by default; the field param reaches each run
/// and the child's steps are summed under the node.
#[tokio::test]
async fn pipeline_per_record() {
    let d = dir("per");
    tagger(&d);
    let r = run(
        &d,
        &format!(
            "[{}, {{ id: e, type: pipeline_executor, pipeline: tag.pipeline.yaml, params: {{ TAG: {{ field: k }} }} }},
              {{ id: f, type: filter_records, condition: {{ field: tag, op: eq, value: b }} }}, {{ id: k, type: keep }}]",
            source(6)
        ),
        "[{ from: g, to: e }, { from: e, to: f }, { from: f, to: k, port: 'true' }]",
    )
    .await;
    assert_eq!(r.status, RunStatus::Succeeded, "{r:?}");
    let e = &r.steps[1];
    assert_eq!((e.records_in, e.records_out), (6, 6));
    let kids = e.children.as_ref().expect("children");
    assert_eq!(kids[0].records_out, 6, "every run's records summed");
    assert_eq!(r.steps[2].records_out, 2, "rows 3 and 6 tagged b");
}

/// Groups by size and by field run the child once per group, with the
/// group's first record giving field params.
#[tokio::test]
async fn pipeline_per_group() {
    let d = dir("group");
    tagger(&d);
    let r = run(
        &d,
        &format!(
            "[{}, {{ id: e, type: pipeline_executor, pipeline: tag.pipeline.yaml, group_size: 4 }}, {FIRSTS}]",
            source(9)
        ),
        "[{ from: g, to: e }, { from: e, to: f }, { from: f, to: fk, port: 'true' }]",
    )
    .await;
    assert_eq!(r.status, RunStatus::Succeeded, "{r:?}");
    assert_eq!(r.steps[1].records_out, 9);
    assert_eq!(r.steps[2].records_out, 3, "4 + 4 + 1");
    let r = run(
        &d,
        &format!(
            "[{}, {{ id: e, type: pipeline_executor, pipeline: tag.pipeline.yaml, group_field: k, params: {{ TAG: {{ field: k }} }} }},
              {FIRSTS},
              {{ id: b, type: filter_records, condition: {{ field: tag, op: eq, value: b }} }}, {{ id: bk, type: keep }}]",
            source(6)
        ),
        "[{ from: g, to: e }, { from: e, to: f }, { from: f, to: fk, port: 'true' }, { from: e, to: b }, { from: b, to: bk, port: 'true' }]",
    )
    .await;
    assert_eq!(r.status, RunStatus::Succeeded, "{r:?}");
    assert_eq!(r.steps[2].records_out, 4, "a a | b | a a | b");
    assert_eq!(r.steps[4].records_out, 2, "both b runs tagged b");
}

/// A workflow child gets the group as its starting result and hands it back.
#[tokio::test]
async fn workflow_per_group() {
    let d = dir("wf");
    passer(&d);
    let r = run(
        &d,
        &format!(
            "[{}, {{ id: e, type: workflow_executor, workflow: pass.workflow.yaml, group_size: 2 }}, {{ id: k, type: keep }}]",
            source(5)
        ),
        "[{ from: g, to: e }, { from: e, to: k }]",
    )
    .await;
    assert_eq!(r.status, RunStatus::Succeeded, "{r:?}");
    assert_eq!(
        (r.steps[1].records_in, r.steps[1].records_out),
        (5, 5),
        "{r:?}"
    );
    let kids = r.steps[1].children.as_ref().expect("children");
    assert_eq!(kids.len(), 2);
}

/// Without input the node runs no child and sends nothing.
#[tokio::test]
async fn no_records_no_runs() {
    let d = dir("empty");
    tagger(&d);
    let r = run(
        &d,
        "[{ id: g, type: data_grid, fields: [{ name: id, type: integer }], rows: [] },
          { id: e, type: pipeline_executor, pipeline: tag.pipeline.yaml }]",
        "[{ from: g, to: e }]",
    )
    .await;
    assert_eq!(r.status, RunStatus::Succeeded, "{r:?}");
    assert_eq!(r.steps[1].records_out, 0);
    assert!(r.steps[1].children.is_none());
}

/// A failed child run sends its group down the error link, and fails the
/// node without one, naming the file.
#[tokio::test]
async fn failed_runs() {
    let d = dir("fail");
    std::fs::write(
        d.join("bad.pipeline.yaml"),
        "apiVersion: smeltd/v1\nkind: Pipeline\nname: b\nnodes:\n  - { id: r, type: from_result, fields: [{ name: id, type: string }] }\n  - { id: o, type: to_result }\nlinks: [{ from: r, to: o }]\n",
    )
    .expect("write");
    let r = run(
        &d,
        &format!(
            "[{}, {{ id: e, type: pipeline_executor, pipeline: bad.pipeline.yaml, group_size: 2 }}, {{ id: k, type: keep }}]",
            source(3)
        ),
        "[{ from: g, to: e }, { from: e, to: k, kind: error }]",
    )
    .await;
    assert_eq!(r.status, RunStatus::Succeeded, "{r:?}");
    assert_eq!((r.steps[1].records_out, r.steps[1].records_error), (0, 3));
    let r = run(
        &d,
        &format!(
            "[{}, {{ id: e, type: pipeline_executor, pipeline: bad.pipeline.yaml }}]",
            source(1)
        ),
        "[{ from: g, to: e }]",
    )
    .await;
    assert_eq!(r.status, RunStatus::Failed);
    let e = r.steps[1].error.as_ref().expect("error");
    assert!(
        e.summary.contains("Pipeline \"bad.pipeline.yaml\" failed"),
        "{e:?}"
    );
}

/// A missing file, the wrong kind, and a loop fail with clear words.
#[tokio::test]
async fn bad_files() {
    let d = dir("bad");
    passer(&d);
    let one = |ty: &str, key: &str, file: &str| {
        format!("[{}, {{ id: e, type: {ty}, {key}: {file} }}]", source(1))
    };
    let r = run(
        &d,
        &one("pipeline_executor", "pipeline", "gone.pipeline.yaml"),
        "[{ from: g, to: e }]",
    )
    .await;
    let e = r.steps[1].error.as_ref().expect("error");
    assert!(
        e.summary.starts_with("Can't read the pipeline file"),
        "{e:?}"
    );
    let r = run(
        &d,
        &one("pipeline_executor", "pipeline", "pass.workflow.yaml"),
        "[{ from: g, to: e }]",
    )
    .await;
    assert_eq!(r.status, RunStatus::Failed, "{r:?}");
    std::fs::write(
        d.join("self.pipeline.yaml"),
        format!(
            "apiVersion: smeltd/v1\nkind: Pipeline\nname: s\nnodes:\n  - {}\n  - {{ id: e, type: pipeline_executor, pipeline: self.pipeline.yaml }}\nlinks: [{{ from: g, to: e }}]\n",
            source(1)
        ),
    )
    .expect("write");
    let r = run(
        &d,
        &one("pipeline_executor", "pipeline", "self.pipeline.yaml"),
        "[{ from: g, to: e }]",
    )
    .await;
    assert_eq!(r.status, RunStatus::Failed, "{r:?}");
    let e = format!("{r:?}");
    assert!(e.contains("runs itself"), "{e}");
}

/// Build refuses an empty file, bad params and bad grouping.
#[test]
fn build_checks() {
    let build = |v: serde_json::Value| {
        PipelineExecutor::build(serde_json::from_value(v).expect("config"))
            .err()
            .map(|d| d.summary)
    };
    assert_eq!(
        build(json!({ "pipeline": " " })).as_deref(),
        Some("Say which pipeline file to run.")
    );
    assert!(build(json!({ "pipeline": "p", "params": { "SMELTD_X": 1 } })).is_some());
    assert!(
        build(json!({ "pipeline": "p", "group_size": 2, "group_field": "k" }))
            .expect("err")
            .contains("not both")
    );
    assert!(build(json!({ "pipeline": "p", "group_size": 2 })).is_none());
    let w = WorkflowExecutor::build(serde_json::from_value(json!({ "workflow": "" })).expect("c"));
    assert_eq!(
        w.err().expect("err").summary,
        "Say which workflow file to run."
    );
    assert!(
        serde_json::from_value::<PipelineExecutorConfig>(json!({ "pipeline": "p", "x": 1 }))
            .is_err()
    );
}

/// Cancelling the run stops the executor and its child.
#[tokio::test]
async fn cancel_stops() {
    let d = dir("cancel");
    std::fs::write(
        d.join("slow.workflow.yaml"),
        "apiVersion: smeltd/v1\nkind: Workflow\nname: s\ntasks:\n  - { id: s, type: start }\n  - { id: w, type: wait, seconds: 60 }\nedges: [{ from: s, to: w }]\n",
    )
    .expect("write");
    let mut reg = Registry::builtin();
    test_steps::register(&mut reg);
    test_steps::register_extra(&mut reg);
    let def = smeltd_spec::Definition::parse(&format!(
        "apiVersion: smeltd/v1\nkind: Pipeline\nname: p\nnodes: [{}, {{ id: e, type: workflow_executor, workflow: slow.workflow.yaml }}]\nlinks: [{{ from: g, to: e }}]\n",
        source(3)
    ))
    .expect("parses");
    let ctx = RunContext::new()
        .with_process_env(std::iter::empty::<(String, String)>())
        .with_definition_dir(&d);
    let cancel = CancellationToken::new();
    let stop = cancel.clone();
    tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        stop.cancel();
    });
    let r = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        crate::run_with(&reg, &def, &ctx, &cancel),
    )
    .await
    .expect("stops quickly")
    .expect("run");
    assert_eq!(r.status, RunStatus::Cancelled, "{r:?}");
    assert_eq!(r.steps[1].status, crate::StepStatus::Cancelled);
}
