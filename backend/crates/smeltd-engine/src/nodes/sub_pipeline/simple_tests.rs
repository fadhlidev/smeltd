//! Tests of `sub_pipeline_simple`, run end to end through [`crate::run_with`]
//! with real pipeline files.

use serde_json::json;

use super::tests::{adder, dir, file, run};
use super::*;
use crate::RunStatus;
use crate::nodes::testing::config;
use crate::registry::Registry;

/// A parent source of `n` records with an integer `order_id` and a text
/// `note`, then `node`, then a filter on `cond` whose `true` port feeds
/// `keep`: the run shows how many records came back matching.
fn parent(n: u32, node: &str, cond: &str) -> (String, String) {
    (
        format!(
            "[{{ id: g, type: generate_records, limit: {n}, fields: [{{ name: order_id, type: integer, value: 1 }}, {{ name: note, value: n }}] }},
              {node},
              {{ id: f, type: filter_records, condition: {cond} }},
              {{ id: k, type: keep }}]"
        ),
        "[{ from: g, to: s }, { from: s, to: f }, { from: f, to: k, port: 'true' }]".into(),
    )
}

/// Renamed in and back out, every record crosses with the child's tag and
/// its own names; unlisted fields cross unchanged.
#[tokio::test]
async fn renames_in_and_out() {
    let d = dir("simple-ok");
    adder(&d);
    let (nodes, links) = parent(
        20000,
        "{ id: s, type: sub_pipeline_simple, pipeline: add.pipeline.yaml, params: { ADD: hi },
           inputs: [{ field: order_id, as: id }], outputs: [{ field: id, as: order_id }] }",
        "{ all: [{ field: tag, op: eq, value: hi }, { field: order_id, op: eq, value: 1 }, { field: note, op: eq, value: n }] }",
    );
    let r = run(&d, &nodes, &links).await;
    assert_eq!(r.status, RunStatus::Succeeded, "{r:?}");
    let s = &r.steps[1];
    assert_eq!((s.records_in, s.records_out), (20000, 20000));
    assert_eq!(r.steps[2].records_out, 20000, "every record matched");
    assert!(s.children.as_ref().is_some_and(|c| c.len() == 3));
}

/// Without `outputs`, the child's names come back as they are.
#[tokio::test]
async fn unlisted_outputs_keep_the_child_names() {
    let d = dir("simple-in");
    adder(&d);
    let (nodes, links) = parent(
        5,
        "{ id: s, type: sub_pipeline_simple, pipeline: add.pipeline.yaml, inputs: [{ field: order_id, as: id }] }",
        "{ field: id, op: eq, value: 1 }",
    );
    let r = run(&d, &nodes, &links).await;
    assert_eq!(r.status, RunStatus::Succeeded, "{r:?}");
    assert_eq!(r.steps[2].records_out, 5);
}

/// Without `inputs`, the child sees this pipeline's names and its
/// interface check fails, naming the child.
#[tokio::test]
async fn without_renames_the_child_check_applies() {
    let d = dir("simple-none");
    adder(&d);
    let (nodes, links) = parent(
        3,
        "{ id: s, type: sub_pipeline_simple, pipeline: add.pipeline.yaml }",
        "{ field: id, op: eq, value: 1 }",
    );
    let r = run(&d, &nodes, &links).await;
    assert_eq!(r.status, RunStatus::Failed);
    let e = r.steps[1].error.as_ref().expect("error");
    assert!(
        e.summary
            .starts_with("Sub-pipeline \"add.pipeline.yaml\" failed"),
        "{e:?}"
    );
}

/// A listed field the records lack fails the node at its entry, on the
/// way in and on the way out.
#[tokio::test]
async fn missing_fields_fail() {
    let d = dir("simple-miss");
    adder(&d);
    for (node, path) in [
        (
            "{ id: s, type: sub_pipeline_simple, pipeline: add.pipeline.yaml, inputs: [{ field: nope, as: id }] }",
            "inputs[0].field",
        ),
        (
            "{ id: s, type: sub_pipeline_simple, pipeline: add.pipeline.yaml,
               inputs: [{ field: order_id, as: id }], outputs: [{ field: nope, as: x }] }",
            "outputs[0].field",
        ),
    ] {
        let (nodes, links) = parent(50000, node, "{ field: id, op: eq, value: 1 }");
        let r = tokio::time::timeout(std::time::Duration::from_secs(20), run(&d, &nodes, &links))
            .await
            .expect("ends");
        assert_eq!(r.status, RunStatus::Failed, "{r:?}");
        let e = r.steps[1].error.as_ref().expect("error");
        assert!(e.summary.contains("no field \"nope\""), "{e:?}");
        let at = e.location.path.as_ref().map(ToString::to_string);
        assert_eq!(at.as_deref(), Some(path));
    }
}

/// A new name another field already has fails the node.
#[tokio::test]
async fn clashing_names_fail() {
    let d = dir("simple-clash");
    adder(&d);
    let (nodes, links) = parent(
        3,
        "{ id: s, type: sub_pipeline_simple, pipeline: add.pipeline.yaml,
           inputs: [{ field: order_id, as: id }], outputs: [{ field: id, as: tag }] }",
        "{ field: tag, op: eq, value: 1 }",
    );
    let r = run(&d, &nodes, &links).await;
    assert_eq!(r.status, RunStatus::Failed);
    let e = r.steps[1].error.as_ref().expect("error");
    assert!(e.summary.contains("already have a field \"tag\""), "{e:?}");
}

/// A child without exactly one input and one output node is refused
/// before it runs.
#[tokio::test]
async fn needs_one_input_and_one_output() {
    let d = dir("simple-shape");
    file(
        &d,
        "gen.pipeline.yaml",
        "[{ id: g, type: generate_records, limit: 5 }, { id: out, type: sub_pipeline_output }]",
        "[{ from: g, to: out }]",
    );
    let r = run(
        &d,
        "[{ id: g, type: generate_records, limit: 3 },
          { id: s, type: sub_pipeline_simple, pipeline: gen.pipeline.yaml },
          { id: k, type: keep }]",
        "[{ from: g, to: s }, { from: s, to: k }]",
    )
    .await;
    assert_eq!(r.status, RunStatus::Failed);
    let e = r.steps[1].error.as_ref().expect("error");
    assert!(
        e.summary
            .contains("exactly one sub_pipeline_input node, it has 0"),
        "{e:?}"
    );
    assert!(r.steps[1].children.is_none(), "child never ran");
}

/// Empty file names, field parameters and bad renames are refused at
/// build, at their key path.
#[test]
fn build_errors() {
    let b = |v| {
        SubPipelineSimple::build(config(v))
            .map(|_| ())
            .expect_err("bad")
    };
    let at = |e: &Diagnostic| e.location.path.as_ref().map(ToString::to_string);
    let e = b(json!({ "pipeline": " " }));
    assert_eq!(e.summary, "Say which pipeline file to run.");
    let e = b(json!({ "pipeline": "a", "params": { "A": { "field": "x" } } }));
    assert!(e.summary.contains("pipeline_executor"), "{e:?}");
    let e = b(json!({ "pipeline": "a", "inputs": [{ "field": "", "as": "x" }] }));
    assert_eq!(at(&e).as_deref(), Some("inputs[0].field"));
    let e = b(
        json!({ "pipeline": "a", "outputs": [{ "field": "a", "as": "x" }, { "field": "b", "as": "x" }] }),
    );
    assert_eq!(at(&e).as_deref(), Some("outputs[1].as"));
    let ok = json!({ "pipeline": "a", "inputs": [{ "field": "a", "as": "b" }] });
    assert!(SubPipelineSimple::build(config(ok)).is_ok());
}

/// Unknown keys, also inside a rename, are refused.
#[test]
fn rejects_unknown_keys() {
    let r = Registry::builtin();
    for v in [
        json!({ "pipeline": "a", "nope": 1 }),
        json!({ "pipeline": "a", "inputs": [{ "field": "a", "as": "b", "to": "c" }] }),
    ] {
        let cfg = serde_json::from_value(v).expect("map");
        assert!(
            r.check_node_config("s", "sub_pipeline_simple", &cfg)
                .is_err()
        );
    }
}
