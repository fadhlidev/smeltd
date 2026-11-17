//! Tests of `select_values`: config checks, layout, conversions, rejections.

use std::sync::Arc;

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use arrow_cast::display::{ArrayFormatter, FormatOptions};
use arrow_schema::DataType;
use serde_json::json;
use smeltd_core::Diagnostic;
use smeltd_spec::Movement;

use super::*;
use crate::nodes::testing::{collect, config, io};
use crate::pipeline::{ERROR_CODE, ERROR_FIELD, ERROR_MESSAGE, Output};

/// Batch `id` text, `n` text, `x` integer.
fn batch() -> RecordBatch {
    let id: ArrayRef = Arc::new(StringArray::from(vec![Some("1"), Some("2"), Some("z")]));
    let n: ArrayRef = Arc::new(StringArray::from(vec![Some("01/02/2024"), None, Some("x")]));
    let x: ArrayRef = Arc::new(Int64Array::from(vec![10, 20, 30]));
    RecordBatch::try_from_iter([("id", id), ("n", n), ("x", x)]).expect("batch")
}

/// Builds from JSON.
fn build(v: serde_json::Value) -> Result<Box<dyn Node>, Diagnostic> {
    SelectValues::build(config(v))
}

/// `(summary, path)` of a build failure.
fn problem(v: serde_json::Value) -> (String, String) {
    let d = build(v).err().expect("fails");
    let p = d.location.path.map(|p| p.to_string()).unwrap_or_default();
    (d.summary, p)
}

/// Field names of a batch.
fn names(b: &RecordBatch) -> Vec<String> {
    b.schema()
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect()
}

/// Column `c` as text, `null` for empty.
fn col(b: &RecordBatch, c: usize) -> Vec<String> {
    let f = ArrayFormatter::try_new(
        b.column(c).as_ref(),
        &FormatOptions::default().with_null("null"),
    )
    .expect("formatter");
    (0..b.num_rows()).map(|r| f.value(r).to_string()).collect()
}

/// Runs on one `batch()` with no error link.
async fn run(v: serde_json::Value) -> Result<RecordBatch, Diagnostic> {
    let out = collect(build(v).expect("build"), vec![batch()]).await?;
    assert_eq!(out.len(), 1);
    Ok(out.into_iter().next().expect("one batch"))
}

/// With no config every field passes, untouched and without copying.
#[tokio::test]
async fn keeps_everything_by_default() {
    let input = batch();
    let out = collect(build(json!({})).expect("build"), vec![input.clone()])
        .await
        .expect("runs");
    assert_eq!(names(&out[0]), ["id", "n", "x"]);
    for c in 0..3 {
        assert!(
            Arc::ptr_eq(out[0].column(c), input.column(c)),
            "column {c} copied"
        );
    }
}

/// `remove` alone drops fields.
#[tokio::test]
async fn removes_fields() {
    let b = run(json!({ "remove": ["n"] })).await.expect("runs");
    assert_eq!(names(&b), ["id", "x"]);
}

/// `fields` picks, orders and renames; `keep_rest` appends the others.
#[tokio::test]
async fn picks_orders_renames() {
    let b = run(json!({ "fields": [{ "name": "x" }, { "name": "id", "rename": "key" }] }))
        .await
        .expect("runs");
    assert_eq!(names(&b), ["x", "key"]);
    let b = run(
        json!({ "fields": [{ "name": "x", "rename": "y" }], "keep_rest": true, "remove": ["n"] }),
    )
    .await
    .expect("runs");
    assert_eq!(names(&b), ["y", "id"]);
}

/// Type changes convert values; same type with no format is left alone.
#[tokio::test]
async fn converts_types() {
    let b = run(json!({ "fields": [
        { "name": "x", "type": "string" },
        { "name": "x", "rename": "d", "type": "big_number", "scale": 2 },
        { "name": "x", "rename": "same", "type": "integer" }
    ] }))
    .await
    .expect("runs");
    assert_eq!(b.schema().field(0).data_type(), &DataType::Utf8);
    assert_eq!(
        b.schema().field(1).data_type(),
        &DataType::Decimal128(38, 2)
    );
    assert_eq!(col(&b, 1), ["10.00", "20.00", "30.00"]);
    assert_eq!(b.schema().field(2).data_type(), &DataType::Int64);
}

/// Without an error link a bad value fails the node, naming it.
#[tokio::test]
async fn bad_value_fails_without_error_link() {
    let d = run(json!({ "fields": [{ "name": "id", "type": "integer" }] }))
        .await
        .expect_err("z is no number");
    assert!(
        d.summary.contains("\"z\" is not a whole number"),
        "{}",
        d.summary
    );
}

/// With an error link bad records go there (first bad field named once per
/// record), good ones go on.
#[tokio::test]
async fn bad_values_go_to_error_link() {
    let node = build(json!({ "fields": [
        { "name": "id", "type": "integer" },
        { "name": "n", "type": "date", "format": { "mask": "%d/%m/%Y" } }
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
    let good = ok_rx.try_recv().expect("good records");
    assert_eq!(col(&good, 0), ["1", "2"]);
    assert_eq!(col(&good, 1), ["2024-02-01", "null"]);
    let bad = err_rx.try_recv().expect("bad records");
    assert_eq!(bad.num_rows(), 1);
    let s = bad.schema();
    let at = |name| col(&bad, s.index_of(name).expect("error field"));
    assert_eq!(at(ERROR_CODE), ["bad_value"]);
    assert_eq!(at(ERROR_FIELD), ["id"]);
    assert_eq!(at(ERROR_MESSAGE), ["\"z\" is not a whole number."]);
    assert_eq!(
        at("id"),
        ["z"],
        "rejected records keep their incoming values"
    );
}

/// A batch of only bad records sends nothing on.
#[tokio::test]
async fn all_bad_sends_nothing() {
    let node = build(json!({ "fields": [{ "name": "n", "type": "integer" }] })).expect("build");
    let (tx, rx) = async_channel::bounded(1);
    tx.try_send(batch().slice(2, 1)).expect("fits");
    drop(tx);
    let (mut nio, out) = io(Some(rx));
    let (err_tx, err_rx) = async_channel::bounded(4);
    nio.output.connect_error(vec![err_tx]);
    node.run(nio).await.expect("runs");
    assert!(out.is_empty());
    assert_eq!(err_rx.len(), 1);
}

/// Field problems found once the fields are known point into the config.
#[tokio::test]
async fn unknown_fields_fail_at_run() {
    let path = |v| async move {
        let d = run(v).await.expect_err("fails");
        (
            d.summary,
            d.location.path.map(|p| p.to_string()).unwrap_or_default(),
        )
    };
    assert_eq!(
        path(json!({ "fields": [{ "name": "idd" }] })).await,
        (
            "The records have no field \"idd\". Did you mean \"id\"?".into(),
            "fields[0].name".into()
        )
    );
    assert_eq!(path(json!({ "remove": ["q"] })).await.1, "remove[0]");
    assert_eq!(
        path(json!({ "fields": [{ "name": "x", "rename": "id" }], "keep_rest": true }))
            .await
            .1,
        "keep_rest"
    );
    let (summary, p) =
        path(json!({ "fields": [{ "name": "x", "type": "date", "format": { "mask": "%d" } }] }))
            .await;
    assert!(summary.contains("format"), "{summary}");
    assert_eq!(p, "fields[0].format");
}

/// The plan is rebuilt when the incoming fields change.
#[tokio::test]
async fn replans_on_new_fields() {
    let other: ArrayRef = Arc::new(Int64Array::from(vec![1]));
    let second = RecordBatch::try_from_iter([("x", other.clone()), ("id", other)]).expect("batch");
    let node = build(json!({ "fields": [{ "name": "id" }] })).expect("build");
    let out = collect(node, vec![batch(), second]).await.expect("runs");
    assert_eq!(out[0].schema().field(0).data_type(), &DataType::Utf8);
    assert_eq!(out[1].schema().field(0).data_type(), &DataType::Int64);
}

/// Config problems found while validating.
#[test]
fn config_errors() {
    let cases = [
        (json!({ "keep_rest": true }), "keep_rest"),
        (json!({ "remove": [""] }), "remove[0]"),
        (json!({ "remove": ["a", "a"] }), "remove[1]"),
        (json!({ "fields": [] }), "fields"),
        (json!({ "fields": [{ "name": " " }] }), "fields[0].name"),
        (
            json!({ "fields": [{ "name": "a", "rename": "" }] }),
            "fields[0].rename",
        ),
        (
            json!({ "fields": [{ "name": "a" }], "remove": ["a"] }),
            "fields[0].name",
        ),
        (
            json!({ "fields": [{ "name": "a" }, { "name": "a" }] }),
            "fields[1].name",
        ),
        (
            json!({ "fields": [{ "name": "a" }, { "name": "b", "rename": "a" }] }),
            "fields[1].rename",
        ),
        (
            json!({ "fields": [{ "name": "a", "scale": 2 }] }),
            "fields[0].scale",
        ),
        (
            json!({ "fields": [{ "name": "a", "type": "big_number", "scale": 40 }] }),
            "fields[0].scale",
        ),
        (
            json!({ "fields": [{ "name": "a", "format": { "mask": "%d" } }] }),
            "fields[0].format",
        ),
    ];
    for (c, path) in cases {
        assert_eq!(problem(c.clone()).1, path, "{c}");
    }
    assert!(
        build(json!({ "fields": [{ "name": "a", "type": "big_number", "scale": 0 }] })).is_ok()
    );
}

/// Later batches reuse the plan; new incoming fields get a new one.
#[tokio::test]
async fn replans_only_when_fields_change() {
    let node = build(json!({ "remove": ["n"] })).expect("build");
    crate::nodes::testing::replans(node, batch()).await;
}
