//! Tests of `if_null` (and the shared `field_value` plan).

use std::sync::Arc;

use arrow_array::{
    ArrayRef, Date32Array, Decimal128Array, Int32Array, ListArray, RecordBatch, StringViewArray,
    types::Int32Type,
};
use arrow_cast::display::{ArrayFormatter, FormatOptions};
use serde_json::json;
use smeltd_core::Diagnostic;

use super::*;
use crate::nodes::testing::{collect, config, io};

/// Builds from JSON.
fn build(v: serde_json::Value) -> Result<Box<dyn Node>, Diagnostic> {
    IfNull::build(config(v))
}

/// `t` (text view), `n` (int32), `d` (date), `m` (decimal 10,2), `l` (list).
fn batch() -> RecordBatch {
    let t: ArrayRef = Arc::new(StringViewArray::from(vec![Some("a"), None, Some("c")]));
    let n: ArrayRef = Arc::new(Int32Array::from(vec![None, Some(2), None]));
    let d: ArrayRef = Arc::new(Date32Array::from(vec![Some(0), None, Some(1)]));
    let m: ArrayRef = Arc::new(
        Decimal128Array::from(vec![None, Some(150), None])
            .with_precision_and_scale(10, 2)
            .expect("decimal"),
    );
    let l: ArrayRef = Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>(vec![
        Some(vec![Some(1)]),
        None,
        None,
    ]));
    RecordBatch::try_from_iter([("t", t), ("n", n), ("d", d), ("m", m), ("l", l)]).expect("batch")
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

/// Path of a run error.
async fn fails(fields: serde_json::Value) -> String {
    let d = run(fields).await.expect_err("fails");
    d.location.path.map(|p| p.to_string()).unwrap_or_default()
}

/// Nulls get the value read as the field's type; types stay.
#[tokio::test]
async fn fills_nulls_keeping_types() {
    let b = run(json!([
        { "field": "t", "value": "none" },
        { "field": "n", "value": 7 },
        { "field": "d", "value": "31/12/1999", "format": { "mask": "%d/%m/%Y" } },
        { "field": "m", "value": "2.5" }
    ]))
    .await
    .expect("run");
    assert_eq!(col(&b, "t"), ["a", "none", "c"]);
    assert_eq!(col(&b, "n"), ["7", "2", "7"]);
    assert_eq!(col(&b, "d"), ["1970-01-01", "1999-12-31", "1970-01-02"]);
    assert_eq!(col(&b, "m"), ["2.50", "1.50", "2.50"]);
    assert_eq!(b.schema(), batch().schema());
}

/// Columns without nulls are passed on as they are.
#[tokio::test]
async fn untouched_without_nulls() {
    let input = batch().slice(0, 1);
    let node = build(json!({ "fields": [{ "field": "t", "value": "x" }] })).expect("build");
    let out = collect(node, vec![input.clone()])
        .await
        .expect("run")
        .remove(0);
    assert_eq!(out.column(0).to_data(), input.column(0).to_data());
}

/// Values that don't fit the field point at the entry.
#[tokio::test]
async fn value_mistakes() {
    assert_eq!(
        fails(json!([{ "field": "x", "value": 1 }])).await,
        "fields[0].field"
    );
    assert_eq!(
        fails(json!([{ "field": "n", "value": "abc" }])).await,
        "fields[0].value"
    );
    assert_eq!(
        fails(json!([{ "field": "n", "value": 3_000_000_000_i64 }])).await,
        "fields[0].value"
    );
    assert_eq!(
        fails(json!([{ "field": "l", "value": "1" }])).await,
        "fields[0].field"
    );
    let p = fails(json!([{ "field": "t", "value": "x", "format": { "decimal": "," } }])).await;
    assert!(p.starts_with("fields[0].format"), "{p}");
}

/// Config mistakes are caught before any record is read.
#[test]
fn config_mistakes() {
    let path = |v: serde_json::Value| {
        let d = build(json!({ "fields": v })).err().expect("invalid");
        d.location.path.map(|p| p.to_string()).unwrap_or_default()
    };
    assert_eq!(path(json!([])), "fields");
    assert_eq!(
        path(json!([{ "field": " ", "value": 1 }])),
        "fields[0].field"
    );
    assert_eq!(
        path(json!([{ "field": "n", "value": null }])),
        "fields[0].value"
    );
    assert_eq!(
        path(json!([{ "field": "n", "value": [1] }])),
        "fields[0].value"
    );
    assert_eq!(
        path(json!([{ "field": "n", "value": 1 }, { "field": "n", "value": 2 }])),
        "fields[1].field"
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
    let node = build(json!({ "fields": [{ "field": "n", "value": 7 }] })).expect("build");
    crate::nodes::testing::replans(node, batch()).await;
}
