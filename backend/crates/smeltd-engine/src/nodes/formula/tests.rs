//! Tests of `formula`.

use std::sync::Arc;

use arrow_array::{ArrayRef, Float64Array, Int64Array, RecordBatch, StringArray};
use arrow_cast::display::{ArrayFormatter, FormatOptions};
use arrow_schema::DataType;
use serde_json::json;
use smeltd_core::Diagnostic;
use smeltd_spec::Movement;

use super::*;
use crate::nodes::testing::{collect, config, io};
use crate::pipeline::{ERROR_CODE, ERROR_FIELD, Output};

/// Builds from JSON.
fn build(v: serde_json::Value) -> Result<Box<dyn Node>, Diagnostic> {
    Formula::build(config(v))
}

/// `(path, summary)` of a build error.
fn problem(v: serde_json::Value) -> (String, String) {
    let d = build(v).err().expect("invalid");
    let p = d.location.path.map(|p| p.to_string()).unwrap_or_default();
    (p, d.summary)
}

/// `Price` (float), `qty` (int), `name` (text).
fn batch() -> RecordBatch {
    let price: ArrayRef = Arc::new(Float64Array::from(vec![Some(2.5), Some(10.0), None]));
    let qty: ArrayRef = Arc::new(Int64Array::from(vec![4, 0, 3]));
    let name: ArrayRef = Arc::new(StringArray::from(vec![Some("ab"), None, Some("7")]));
    RecordBatch::try_from_iter([("Price", price), ("qty", qty), ("name", name)]).expect("batch")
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

/// SQL expressions over fields, keeping field-name case, chaining earlier
/// results, and sharing incoming columns.
#[tokio::test]
async fn evaluates_expressions() {
    let node = build(json!({ "fields": [
        { "name": "total", "expression": "Price * qty" },
        { "name": "label", "expression": "upper(name) || '-' || CAST(qty AS VARCHAR)" },
        { "name": "big", "expression": "CASE WHEN total > 9 THEN 'yes' ELSE 'no' END" },
        { "name": "tmp", "expression": "qty + 1", "remove": true },
        { "name": "twice", "expression": "tmp * 2" }
    ] }))
    .expect("build");
    let input = batch();
    let out = collect(node, vec![input.clone(), input.clone()])
        .await
        .expect("runs");
    let b = &out[0];
    assert_eq!(col(b, "total"), ["10.0", "0.0", "null"]);
    assert_eq!(col(b, "label"), ["AB-4", "null", "7-3"]);
    assert_eq!(col(b, "big"), ["yes", "no", "no"]);
    assert!(b.column_by_name("tmp").is_none());
    assert_eq!(col(b, "twice"), ["10", "2", "8"]);
    for c in 0..input.num_columns() {
        assert!(
            Arc::ptr_eq(b.column(c), input.column(c)),
            "column {c} copied"
        );
    }
    assert_eq!(out[1].num_rows(), 3);
}

/// `type` converts the result; values that don't fit go to the error link.
#[tokio::test]
async fn typed_results_reject_bad_values() {
    let node = build(json!({ "fields": [
        { "name": "n", "expression": "name", "type": "integer" },
        { "name": "m", "expression": "Price", "type": "big_number", "scale": 1 }
    ] }))
    .expect("build");
    let (tx, rx) = async_channel::bounded(1);
    tx.try_send(batch()).expect("fits");
    drop(tx);
    let (mut nio, out) = io(Some(rx));
    let mut output = Output::new(Movement::Copy, Arc::default());
    let (ok_tx, ok_rx) = async_channel::bounded(4);
    let (err_tx, err_rx) = async_channel::bounded(4);
    output.connect(None, ok_tx);
    output.connect_error(vec![err_tx]);
    nio.output = output;
    drop(out);
    node.run(nio).await.expect("runs");
    let ok = ok_rx.try_recv().expect("passed");
    assert_eq!(
        ok.schema().field_with_name("n").expect("n").data_type(),
        &DataType::Int64
    );
    assert_eq!(col(&ok, "n"), ["null", "7"]);
    assert_eq!(
        ok.schema().field_with_name("m").expect("m").data_type(),
        &DataType::Decimal128(38, 1)
    );
    assert_eq!(col(&ok, "m"), ["10.0", "null"]);
    let bad = err_rx.try_recv().expect("rejected");
    assert_eq!(col(&bad, "name"), ["ab"]);
    assert_eq!(col(&bad, ERROR_CODE), ["bad_value"]);
    assert_eq!(col(&bad, ERROR_FIELD), ["n"]);
}

/// Mistakes found once the incoming fields are known, and evaluation errors.
#[tokio::test]
async fn run_time_mistakes() {
    let fail = |fields| async move {
        let d = run(fields).await.expect_err("fails");
        let p = d.location.path.map(|p| p.to_string()).unwrap_or_default();
        (p, d.summary)
    };
    let (p, s) = fail(json!([{ "name": "x", "expression": "prise + 1" }])).await;
    assert_eq!(p, "fields[0].expression");
    assert!(
        s.starts_with("The expression of \"x\" can't be used"),
        "{s}"
    );
    let (p, _) = fail(json!([{ "name": "x", "expression": "nope(qty)" }])).await;
    assert_eq!(p, "fields[0].expression");
    let (p, s) = fail(json!([{ "name": "qty", "expression": "1" }])).await;
    assert_eq!(p, "fields[0].name");
    assert!(s.contains("already have a field \"qty\""), "{s}");
    let (p, _) = fail(json!([{ "name": "x", "expression": "qty > 1", "type": "date" }])).await;
    assert_eq!(p, "fields[0].type");
    let (_, s) = fail(json!([{ "name": "x", "expression": "qty / 0" }])).await;
    assert_eq!(s, "\"x\" could not be calculated.");
}

/// Config mistakes, found while validating (syntax included).
#[test]
fn definition_mistakes() {
    assert_eq!(
        problem(json!({ "fields": [] })).1,
        "Add at least one field to compute."
    );
    let one = |f: serde_json::Value| problem(json!({ "fields": [f] }));
    assert_eq!(
        one(json!({ "name": "", "expression": "1" })).0,
        "fields[0].name"
    );
    assert_eq!(
        one(json!({ "name": "x", "expression": " " })).0,
        "fields[0].expression"
    );
    let (p, s) = one(json!({ "name": "x", "expression": "1 +* 2" }));
    assert_eq!(p, "fields[0].expression");
    assert!(s.starts_with("The expression of \"x\" is not valid"), "{s}");
    assert_eq!(
        one(json!({ "name": "x", "expression": "1", "scale": 2 })).0,
        "fields[0].scale"
    );
    let twice = problem(json!({ "fields": [
        { "name": "x", "expression": "1" },
        { "name": "x", "expression": "2" }
    ] }));
    assert_eq!(twice.0, "fields[1].name");
}

/// The plan is rebuilt when incoming types change.
#[tokio::test]
async fn replans_when_fields_change() {
    let node = build(json!({ "fields": [{ "name": "y", "expression": "x + 1" }] })).expect("build");
    let ints: ArrayRef = Arc::new(Int64Array::from(vec![1]));
    let floats: ArrayRef = Arc::new(Float64Array::from(vec![1.5]));
    let a = RecordBatch::try_from_iter([("x", ints)]).expect("batch");
    let b = RecordBatch::try_from_iter([("x", floats)]).expect("batch");
    let out = collect(node, vec![a.clone(), a, b]).await.expect("runs");
    assert_eq!(col(&out[1], "y"), ["2"]);
    assert_eq!(col(&out[2], "y"), ["2.5"]);
}

/// Downstream that stops listening ends the node quietly.
#[tokio::test]
async fn stops_when_downstream_closes() {
    let node = build(json!({ "fields": [{ "name": "y", "expression": "qty" }] })).expect("build");
    let (tx, rx) = async_channel::bounded(2);
    tx.try_send(batch()).expect("fits");
    tx.try_send(batch()).expect("fits");
    drop(tx);
    let (nio, out) = io(Some(rx));
    drop(out);
    node.run(nio).await.expect("quiet");
}

/// Later batches reuse the plan; new incoming fields get a new one.
#[tokio::test]
async fn replans_only_when_fields_change() {
    let node = build(json!({ "fields": [{ "name": "total", "expression": "Price * qty" }] }))
        .expect("build");
    crate::nodes::testing::replans(node, batch()).await;
}
