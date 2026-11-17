//! Tests of `null_if`.

use std::sync::Arc;

use arrow_array::{ArrayRef, Date32Array, Float64Array, Int32Array, RecordBatch, StringViewArray};
use arrow_cast::display::{ArrayFormatter, FormatOptions};
use serde_json::json;
use smeltd_core::Diagnostic;

use super::*;
use crate::nodes::testing::{collect, config, io};

/// Builds from JSON.
fn build(v: serde_json::Value) -> Result<Box<dyn Node>, Diagnostic> {
    NullIf::build(config(v))
}

/// `t` (text view), `n` (int32), `d` (date), `f` (float).
fn batch() -> RecordBatch {
    let t: ArrayRef = Arc::new(StringViewArray::from(vec![Some("N/A"), None, Some("n/a")]));
    let n: ArrayRef = Arc::new(Int32Array::from(vec![Some(-1), Some(2), None]));
    let d: ArrayRef = Arc::new(Date32Array::from(vec![Some(0), Some(1), Some(0)]));
    let f: ArrayRef = Arc::new(Float64Array::from(vec![0.5, 1.0, 0.5]));
    RecordBatch::try_from_iter([("t", t), ("n", n), ("d", d), ("f", f)]).expect("batch")
}

/// Column `name` of `b` as text.
fn col(b: &RecordBatch, name: &str) -> Vec<String> {
    let c = b.column_by_name(name).expect("column");
    let opts = FormatOptions::default().with_null("null");
    let f = ArrayFormatter::try_new(c.as_ref(), &opts).expect("formatter");
    (0..b.num_rows()).map(|r| f.value(r).to_string()).collect()
}

/// Runs `fields` over [`batch`].
async fn run(fields: serde_json::Value) -> Result<RecordBatch, Diagnostic> {
    let node = build(json!({ "fields": fields })).expect("build");
    Ok(collect(node, vec![batch()]).await?.remove(0))
}

/// Equal values become null (exact match, typed); types stay.
#[tokio::test]
async fn blanks_equal_values() {
    let b = run(json!([
        { "field": "t", "value": "N/A" },
        { "field": "n", "value": -1 },
        { "field": "d", "value": "01/01/1970", "format": { "mask": "%d/%m/%Y" } },
        { "field": "f", "value": "0.5" }
    ]))
    .await
    .expect("run");
    assert_eq!(col(&b, "t"), ["null", "null", "n/a"]);
    assert_eq!(col(&b, "n"), ["null", "2", "null"]);
    assert_eq!(col(&b, "d"), ["null", "1970-01-02", "null"]);
    assert_eq!(col(&b, "f"), ["null", "1.0", "null"]);
    let types = |b: &RecordBatch| {
        b.schema()
            .fields()
            .iter()
            .map(|f| f.data_type().clone())
            .collect::<Vec<_>>()
    };
    assert_eq!(types(&b), types(&batch()));
    assert!(b.schema().field(2).is_nullable(), "d may now hold nulls");
}

/// No match: the column is passed on as it is.
#[tokio::test]
async fn untouched_without_matches() {
    let input = batch();
    let node = build(json!({ "fields": [{ "field": "n", "value": 99 }] })).expect("build");
    let out = collect(node, vec![input.clone()])
        .await
        .expect("run")
        .remove(0);
    assert_eq!(out.column(1).to_data(), input.column(1).to_data());
}

/// Values that don't fit the field point at the entry.
#[tokio::test]
async fn value_mistakes() {
    let d = run(json!([{ "field": "n", "value": "x" }]))
        .await
        .expect_err("fails");
    let p = d.location.path.map(|p| p.to_string()).unwrap_or_default();
    assert_eq!(p, "fields[0].value");
    assert!(
        build(json!({ "fields": [{ "field": "n", "value": null }] })).is_err(),
        "null value"
    );
}

/// Downstream that stops listening ends the node quietly.
#[tokio::test]
async fn stops_when_downstream_closes() {
    let node = build(json!({ "fields": [{ "field": "n", "value": 0 }] })).expect("build");
    let (tx, rx) = async_channel::bounded(2);
    tx.try_send(batch()).expect("fits");
    tx.try_send(batch()).expect("fits");
    drop(tx);
    let (io, out) = io(Some(rx));
    drop(out);
    node.run(io).await.expect("quiet end");
}

/// Later batches reuse the plan; new incoming fields get a new one.
#[tokio::test]
async fn replans_only_when_fields_change() {
    let node = build(json!({ "fields": [{ "field": "n", "value": -1 }] })).expect("build");
    crate::nodes::testing::replans(node, batch()).await;
}
