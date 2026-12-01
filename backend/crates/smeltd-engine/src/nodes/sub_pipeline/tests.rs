//! Tests of `sub_pipeline` and its interface nodes, run end to end through
//! [`crate::run_with`] with real pipeline files.

use std::path::{Path, PathBuf};

use serde_json::json;
use tokio_util::sync::CancellationToken;

use super::*;
use crate::nodes::testing::{collect, config};
use crate::registry::{Registry, test_steps};
use crate::{RunContext, RunReport, RunStatus};

/// A fresh temp folder for one test.
pub(super) fn dir(name: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!("smeltd-sub-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).expect("dir");
    d
}

/// Writes a pipeline file named `name` in `d`.
pub(super) fn file(d: &Path, name: &str, nodes: &str, links: &str) {
    std::fs::write(
        d.join(name),
        format!("apiVersion: smeltd/v1\nkind: Pipeline\nname: c\nparams: {{ ADD: {{ type: string, default: x }} }}\nnodes: {nodes}\nlinks: {links}\n"),
    )
    .expect("write");
}

/// The child most tests use: adds a constant from `ADD`, then hands back.
pub(super) fn adder(d: &Path) {
    file(
        d,
        "add.pipeline.yaml",
        "[{ id: in, type: sub_pipeline_input, fields: [{ name: id, type: integer }] },
          { id: c, type: add_constants, fields: [{ name: tag, value: '${ADD}' }] },
          { id: out, type: sub_pipeline_output }]",
        "[{ from: in, to: c }, { from: c, to: out }]",
    );
}

/// Runs the parent pipeline YAML (nodes, links) from folder `d`.
pub(super) async fn run(d: &Path, nodes: &str, links: &str) -> RunReport {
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

/// Records go through the child and come back changed; its steps show
/// under the node, and params reach it.
#[tokio::test]
async fn runs_records_through_the_child() {
    let d = dir("ok");
    adder(&d);
    let r = run(
        &d,
        "[{ id: g, type: generate_records, limit: 20000, fields: [{ name: id, type: integer, value: 1 }] },
          { id: s, type: sub_pipeline, pipeline: add.pipeline.yaml, params: { ADD: hi } },
          { id: k, type: keep }]",
        "[{ from: g, to: s }, { from: s, to: k }]",
    )
    .await;
    assert_eq!(r.status, RunStatus::Succeeded, "{r:?}");
    let s = &r.steps[1];
    assert_eq!((s.records_in, s.records_out), (20000, 20000));
    let kids = s.children.as_ref().expect("children");
    let ids: Vec<_> = kids
        .iter()
        .map(|k| (k.id.as_str(), k.records_out))
        .collect();
    assert_eq!(ids, [("in", 20000), ("c", 20000), ("out", 0)]);
}

/// The child's tag field holds the param value.
#[tokio::test]
async fn params_reach_the_child() {
    let d = dir("param");
    adder(&d);
    file(
        &d,
        "check.pipeline.yaml",
        "[{ id: in, type: sub_pipeline_input },
          { id: f, type: filter_records, condition: { field: tag, op: eq, value: hi } },
          { id: out, type: sub_pipeline_output }]",
        "[{ from: in, to: f }, { from: f, to: out, port: 'true' }]",
    );
    let r = run(
        &d,
        "[{ id: g, type: generate_records, limit: 3, fields: [{ name: id, type: integer, value: 1 }] },
          { id: s, type: sub_pipeline, pipeline: add.pipeline.yaml, params: { ADD: hi } },
          { id: t, type: sub_pipeline, pipeline: check.pipeline.yaml },
          { id: k, type: keep }]",
        "[{ from: g, to: s }, { from: s, to: t }, { from: t, to: k }]",
    )
    .await;
    assert_eq!(r.status, RunStatus::Succeeded, "{r:?}");
    assert_eq!(r.steps[2].records_out, 3, "every record tagged hi");
}

/// A failing child node, a missing file and an interface mismatch fail the
/// node with words that name the file.
#[tokio::test]
async fn failures_name_the_child() {
    let d = dir("fail");
    adder(&d);
    let r = run(
        &d,
        "[{ id: g, type: generate_records, limit: 3, fields: [{ name: id, value: a }] },
          { id: s, type: sub_pipeline, pipeline: add.pipeline.yaml }]",
        "[{ from: g, to: s }]",
    )
    .await;
    assert_eq!(r.status, RunStatus::Failed);
    let e = r.steps[1].error.as_ref().expect("error");
    assert_eq!(
        e.summary,
        "Sub-pipeline \"add.pipeline.yaml\" failed: Field \"id\" is text, but the sub-pipeline expects a whole number."
    );
    let r = run(
        &d,
        "[{ id: s, type: sub_pipeline, pipeline: gone.pipeline.yaml }]",
        "[]",
    )
    .await;
    let e = r.steps[0].error.as_ref().expect("error");
    assert!(
        e.summary
            .starts_with("Can't read the pipeline file \"gone.pipeline.yaml\""),
        "{e:?}"
    );
}

/// A pipeline that runs itself as a sub-pipeline fails instead of looping.
#[tokio::test]
async fn refuses_loops() {
    let d = dir("loop");
    file(
        &d,
        "self.pipeline.yaml",
        "[{ id: s, type: sub_pipeline, pipeline: self.pipeline.yaml }]",
        "[]",
    );
    let r = run(
        &d,
        "[{ id: s, type: sub_pipeline, pipeline: self.pipeline.yaml }]",
        "[]",
    )
    .await;
    assert_eq!(r.status, RunStatus::Failed);
    let e = r.steps[0].error.as_ref().expect("error");
    assert!(e.summary.contains("runs itself"), "{e:?}");
}

/// A child without an input node still runs as a source; the records given
/// to it are drained, not left blocking the parent.
#[tokio::test]
async fn child_without_input_is_a_source() {
    let d = dir("src");
    file(
        &d,
        "gen.pipeline.yaml",
        "[{ id: g, type: generate_records, limit: 5 }, { id: out, type: sub_pipeline_output }]",
        "[{ from: g, to: out }]",
    );
    let r = run(
        &d,
        "[{ id: g, type: generate_records, limit: 100000 },
          { id: s, type: sub_pipeline, pipeline: gen.pipeline.yaml },
          { id: k, type: keep }]",
        "[{ from: g, to: s }, { from: s, to: k }]",
    )
    .await;
    assert_eq!(r.status, RunStatus::Succeeded, "{r:?}");
    assert_eq!(r.steps[1].records_out, 5);
}

/// Field values, empty file names and bad names are refused at build.
#[test]
fn build_errors() {
    let b = |v| SubPipeline::build(config(v)).map(|_| ()).expect_err("bad");
    let e = b(json!({ "pipeline": "a", "params": { "A": { "field": "x" } } }));
    assert!(e.summary.contains("pipeline_executor"), "{e:?}");
    let e = b(json!({ "pipeline": " " }));
    assert_eq!(e.summary, "Say which pipeline file to run.");
    let e = b(json!({ "pipeline": "a", "params": { "today": 1 } }));
    assert!(e.summary.contains("set by smeltd itself"), "{e:?}");
    assert!(SubPipeline::build(config(json!({ "pipeline": "a" }))).is_ok());
}

/// Run outside a sub-pipeline, the input node sends nothing and the
/// output node passes records on.
#[tokio::test]
async fn interface_nodes_alone() {
    let input = SubPipelineInput::build(config(json!({}))).expect("build");
    assert!(collect(input, Vec::new()).await.expect("run").is_empty());
    let b = arrow_array::RecordBatch::try_from_iter([(
        "id",
        Arc::new(arrow_array::Int64Array::from(vec![1, 2])) as arrow_array::ArrayRef,
    )])
    .expect("batch");
    let output = SubPipelineOutput::build(config(json!({}))).expect("build");
    assert_eq!(
        collect(output, vec![b.clone()]).await.expect("run"),
        std::slice::from_ref(&b)
    );
    let output =
        SubPipelineOutput::build(config(json!({ "fields": [{ "name": "x" }] }))).expect("build");
    let e = collect(output, vec![b]).await.expect_err("missing");
    assert!(e.summary.contains("returned by"), "{e:?}");
    let e = SubPipelineInput::build(config(json!({ "only_listed": true })))
        .map(|_| ())
        .expect_err("bad");
    assert!(e.summary.contains("only_listed"));
}

/// Unknown keys are refused.
#[test]
fn rejects_unknown_keys() {
    let r = Registry::builtin();
    let cfg = serde_json::from_value(json!({ "pipeline": "a", "nope": 1 })).expect("map");
    assert!(r.check_node_config("s", "sub_pipeline", &cfg).is_err());
}

/// Cancelling the run stops the child too, and the node reports cancelled
/// rather than failed.
#[tokio::test]
async fn cancel_reaches_the_child() {
    let d = dir("cancel");
    adder(&d);
    let def = smeltd_spec::Definition::parse(
        "apiVersion: smeltd/v1\nkind: Pipeline\nname: p\nnodes:\n  - { id: g, type: generate_records, limit: 1000000000000, fields: [{ name: id, type: integer, value: 1 }] }\n  - { id: s, type: sub_pipeline, pipeline: add.pipeline.yaml }\nlinks: [{ from: g, to: s }]\n",
    )
    .expect("parses");
    let ctx = RunContext::new()
        .with_process_env(std::iter::empty::<(String, String)>())
        .with_definition_dir(&d);
    let cancel = CancellationToken::new();
    let stop = cancel.clone();
    tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        stop.cancel();
    });
    let r = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        crate::run_with(&Registry::builtin(), &def, &ctx, &cancel),
    )
    .await
    .expect("stops quickly")
    .expect("run");
    assert_eq!(r.status, RunStatus::Cancelled, "{r:?}");
    assert_eq!(r.steps[1].status, crate::StepStatus::Cancelled);
}
