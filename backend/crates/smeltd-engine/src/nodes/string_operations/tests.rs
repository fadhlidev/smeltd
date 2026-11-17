//! Tests of `string_operations`.

use std::sync::Arc;

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray, StringViewArray};
use arrow_cast::display::{ArrayFormatter, FormatOptions};
use serde_json::json;
use smeltd_core::Diagnostic;

use super::*;
use crate::nodes::testing::{collect, config, io};

/// Builds from JSON.
fn build(v: serde_json::Value) -> Result<Box<dyn Node>, Diagnostic> {
    StringOperations::build(config(v))
}

/// `(path, summary)` of a build error.
fn problem(v: serde_json::Value) -> (String, String) {
    let d = build(v).err().expect("invalid");
    let p = d.location.path.map(|p| p.to_string()).unwrap_or_default();
    (p, d.summary)
}

/// `s` (text), `n` (int), `v` (text view).
fn batch() -> RecordBatch {
    let s: ArrayRef = Arc::new(StringArray::from(vec![
        Some("  hello World 42 "),
        None,
        Some("x"),
    ]));
    let n: ArrayRef = Arc::new(Int64Array::from(vec![1, 2, 3]));
    let v: ArrayRef = Arc::new(StringViewArray::from(vec![Some("a1"), Some("b"), None]));
    RecordBatch::try_from_iter([("s", s), ("n", n), ("v", v)]).expect("batch")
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

/// Field names of `b`, in order.
fn names(b: &RecordBatch) -> Vec<String> {
    b.schema()
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect()
}

/// Operations apply in a fixed order: trim, digits, case, pad.
#[tokio::test]
async fn applies_operations_in_place() {
    let input = batch();
    let node = build(json!({ "fields": [
        { "field": "s", "trim": "both", "case": "upper", "digits": "remove" },
        { "field": "v", "pad": { "length": 3, "with": "0", "side": "left" } }
    ] }))
    .expect("build");
    let out = collect(node, vec![input.clone()]).await.expect("runs");
    let b = &out[0];
    assert_eq!(names(b), ["s", "n", "v"]);
    assert_eq!(col(b, "s"), ["HELLO WORLD ", "null", "X"]);
    assert_eq!(col(b, "v"), ["0a1", "00b", "null"]);
    assert!(
        Arc::ptr_eq(b.column(1), input.column(1)),
        "untouched copied"
    );
}

/// `out` keeps the source and appends the result.
#[tokio::test]
async fn writes_to_new_fields() {
    let b = run(json!([
        { "field": "s", "out": "left", "trim": "left" },
        { "field": "s", "out": "right", "trim": "right", "case": "title" },
        { "field": "s", "out": "num", "digits": "only" },
        { "field": "s", "out": "low", "case": "lower", "trim": "both",
          "pad": { "length": 4, "side": "right" } }
    ]))
    .await
    .expect("runs");
    assert_eq!(names(&b), ["s", "n", "v", "left", "right", "num", "low"]);
    assert_eq!(col(&b, "s")[0], "  hello World 42 ");
    assert_eq!(col(&b, "left"), ["hello World 42 ", "null", "x"]);
    assert_eq!(col(&b, "right"), ["  Hello World 42", "null", "X"]);
    assert_eq!(col(&b, "num"), ["42", "null", ""]);
    // Longer values are not cut.
    assert_eq!(col(&b, "low"), ["hello world 42", "null", "x   "]);
}

/// The plan is rebuilt when incoming fields change.
#[tokio::test]
async fn replans_when_fields_change() {
    let node = build(json!({ "fields": [{ "field": "s", "case": "upper" }] })).expect("build");
    let small =
        RecordBatch::try_from_iter([("s", Arc::new(StringArray::from(vec!["q"])) as ArrayRef)])
            .expect("batch");
    let out = collect(node, vec![batch(), small]).await.expect("runs");
    assert_eq!(col(&out[0], "s")[2], "X");
    assert_eq!(names(&out[1]), ["s"]);
    assert_eq!(col(&out[1], "s"), ["Q"]);
}

/// Mistakes found once incoming fields are known.
#[tokio::test]
async fn run_time_mistakes() {
    let fail = |fields| async move {
        let d = run(fields).await.expect_err("fails");
        let p = d.location.path.map(|p| p.to_string()).unwrap_or_default();
        (p, d.summary)
    };
    let (p, s) = fail(json!([{ "field": "ss", "case": "upper" }])).await;
    assert_eq!(p, "fields[0].field");
    assert_eq!(s, "There is no field \"ss\" here. Did you mean \"s\"?");
    let (p, s) = fail(json!([{ "field": "n", "case": "upper" }])).await;
    assert_eq!(p, "fields[0].field");
    assert!(s.contains("is not text"), "{s}");
    let (p, _) = fail(json!([{ "field": "s", "out": "n", "case": "upper" }])).await;
    assert_eq!(p, "fields[0].out");
}

/// Config mistakes, found while validating.
#[test]
fn definition_mistakes() {
    assert_eq!(
        problem(json!({ "fields": [] })).1,
        "Add at least one field to change."
    );
    let one = |f: serde_json::Value| problem(json!({ "fields": [f] }));
    let (p, s) = one(json!({ "field": "s" }));
    assert_eq!(p, "fields[0]");
    assert!(s.starts_with("Pick at least one operation"), "{s}");
    assert_eq!(
        one(json!({ "field": "", "trim": "both" })).0,
        "fields[0].field"
    );
    assert_eq!(
        one(json!({ "field": "s", "out": " ", "trim": "both" })).0,
        "fields[0].out"
    );
    assert_eq!(
        one(json!({ "field": "s", "pad": { "length": 0 } })).0,
        "fields[0].pad.length"
    );
    assert_eq!(
        one(json!({ "field": "s", "pad": { "length": 2, "with": "" } })).0,
        "fields[0].pad.with"
    );
    let twice = |a: serde_json::Value, b: serde_json::Value| problem(json!({ "fields": [a, b] }));
    let (p, s) = twice(
        json!({ "field": "s", "trim": "both" }),
        json!({ "field": "s", "case": "upper" }),
    );
    assert_eq!(p, "fields[1].field");
    assert!(s.contains("twice"), "{s}");
    let (p, _) = twice(
        json!({ "field": "s", "out": "o", "trim": "both" }),
        json!({ "field": "v", "out": "o", "case": "upper" }),
    );
    assert_eq!(p, "fields[1].out");
}

/// Downstream that stops listening ends the node quietly.
#[tokio::test]
async fn stops_when_downstream_closes() {
    let node = build(json!({ "fields": [{ "field": "s", "case": "upper" }] })).expect("build");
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
    let node = build(json!({ "fields": [{ "field": "s", "case": "upper" }] })).expect("build");
    crate::nodes::testing::replans(node, batch()).await;
}
