//! Tests of `from_result`.

use std::sync::Arc;

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use serde_json::json;
use smeltd_core::Diagnostic;

use super::*;
use crate::nodes::testing::{config, io};
use crate::result::{ResultIo, TaskResult};

/// Batch with an integer `id` and a text `name`, `n` records.
fn batch(n: i64) -> RecordBatch {
    let id: ArrayRef = Arc::new(Int64Array::from_iter_values(0..n));
    let name: ArrayRef = Arc::new(StringArray::from_iter_values(
        (0..n).map(|i| format!("r{i}")),
    ));
    RecordBatch::try_from_iter([("id", id), ("name", name)]).expect("batch")
}

/// Runs the node with `previous` as the previous task's records.
async fn run(
    cfg: serde_json::Value,
    previous: Vec<RecordBatch>,
) -> Result<Vec<RecordBatch>, Diagnostic> {
    let node = FromResult::build(config(cfg))?;
    let (mut io, out) = io(None);
    io.result = Arc::new(ResultIo::new(Arc::new(TaskResult {
        records: previous,
        ..TaskResult::default()
    })));
    node.run(io).await?;
    let mut sent = Vec::new();
    while let Ok(b) = out.try_recv() {
        sent.push(b);
    }
    Ok(sent)
}

/// Path of a diagnostic, as text.
fn path(d: &Diagnostic) -> Option<String> {
    d.location.path.as_ref().map(ToString::to_string)
}

/// Without fields the kept batches go out as they are, sharing columns.
#[tokio::test]
async fn sends_previous_records() {
    let prev = vec![batch(3), batch(2)];
    let out = run(json!({}), prev.clone()).await.expect("run");
    assert_eq!(out, prev);
    assert!(Arc::ptr_eq(out[0].column(0), prev[0].column(0)));
}

/// No previous result: nothing is sent.
#[tokio::test]
async fn empty_previous_sends_nothing() {
    assert!(run(json!({}), Vec::new()).await.expect("run").is_empty());
    let cfg = json!({ "fields": [{ "name": "id" }] });
    assert!(run(cfg, Vec::new()).await.expect("run").is_empty());
}

/// Fields pick and order columns; their types are checked.
#[tokio::test]
async fn picks_fields_in_order() {
    let cfg = json!({ "fields": [{ "name": "name", "type": "string" }, { "name": "id", "type": "integer" }] });
    let out = run(cfg, vec![batch(2), batch(1)]).await.expect("run");
    assert_eq!(out.len(), 2);
    let names: Vec<_> = out[0]
        .schema()
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect();
    assert_eq!(names, ["name", "id"]);
    assert!(
        Arc::ptr_eq(out[0].schema_ref(), out[1].schema_ref()),
        "plan reused"
    );
    assert_eq!(out[1].num_rows(), 1);
}

/// A missing field fails at its name, with a suggestion.
#[tokio::test]
async fn missing_field_fails() {
    let e = run(json!({ "fields": [{ "name": "nme" }] }), vec![batch(1)])
        .await
        .expect_err("missing");
    assert!(e.summary.contains("\"nme\""), "{}", e.summary);
    assert!(e.summary.contains("Did you mean \"name\""), "{}", e.summary);
    assert_eq!(path(&e).as_deref(), Some("fields[0].name"));
}

/// A field of another type fails at its type.
#[tokio::test]
async fn wrong_type_fails() {
    let e = run(
        json!({ "fields": [{ "name": "id", "type": "date" }] }),
        vec![batch(1)],
    )
    .await
    .expect_err("type");
    assert!(e.summary.contains("is integer, not date"), "{}", e.summary);
    assert_eq!(path(&e).as_deref(), Some("fields[0].type"));
}

/// A type smeltd doesn't name is shown as its Arrow type.
#[tokio::test]
async fn foreign_type_is_described() {
    let col: ArrayRef = Arc::new(arrow_array::UInt8Array::from(vec![1]).slice(0, 1));
    let odd: ArrayRef = Arc::new(arrow_array::NullArray::new(1));
    let b = RecordBatch::try_from_iter([("u", col), ("z", odd)]).expect("batch");
    let e = run(
        json!({ "fields": [{ "name": "z", "type": "string" }] }),
        vec![b],
    )
    .await
    .expect_err("type");
    assert!(e.summary.contains("is Null, not string"), "{}", e.summary);
}

/// Batches with other fields: without `fields` the node fails; with
/// `fields` it re-plans and goes on.
#[tokio::test]
async fn changing_fields() {
    let other =
        RecordBatch::try_from_iter([("id", Arc::new(Int64Array::from(vec![9])) as ArrayRef)])
            .expect("batch");
    let e = run(json!({}), vec![batch(1), other.clone()])
        .await
        .expect_err("differs");
    assert!(e.summary.contains("different fields"), "{}", e.summary);
    assert!(
        e.detail
            .as_deref()
            .is_some_and(|d| d.contains("now: id Int64"))
    );
    let out = run(
        json!({ "fields": [{ "name": "id" }] }),
        vec![batch(1), other],
    )
    .await
    .expect("run");
    assert_eq!(out.len(), 2);
    assert_eq!(out[1].num_rows(), 1);
}

/// Same fields with other nullability still count as the same.
#[tokio::test]
async fn nullability_does_not_matter() {
    let a = batch(1);
    let schema = Schema::new(
        a.schema()
            .fields()
            .iter()
            .map(|f| f.as_ref().clone().with_nullable(false))
            .collect::<Vec<_>>(),
    );
    let b = RecordBatch::try_new(Arc::new(schema), a.columns().to_vec()).expect("batch");
    assert_eq!(run(json!({}), vec![a, b]).await.expect("run").len(), 2);
}

/// Stops once nobody listens downstream.
#[tokio::test]
async fn stops_when_downstream_is_gone() {
    let node = FromResult::build(config(json!({}))).expect("build");
    let (mut io, out) = io(None);
    io.result = Arc::new(ResultIo::new(Arc::new(TaskResult {
        records: vec![batch(1), batch(1)],
        ..TaskResult::default()
    })));
    drop(out);
    node.run(io).await.expect("run");
}

/// A field listed twice is refused at its second entry.
#[test]
fn rejects_duplicate_fields() {
    let Err(e) = FromResult::build(config(
        json!({ "fields": [{ "name": "a" }, { "name": "a" }] }),
    )) else {
        panic!("duplicate accepted");
    };
    assert_eq!(path(&e).as_deref(), Some("fields[1].name"));
}

/// Unknown keys are rejected.
#[test]
fn rejects_unknown_keys() {
    let r = crate::registry::Registry::builtin();
    let cfg = serde_json::from_value(json!({ "limit": 1 })).expect("map");
    assert!(r.check_node_config("f", "from_result", &cfg).is_err());
}
