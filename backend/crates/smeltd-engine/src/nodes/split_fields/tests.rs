//! Tests of `split_fields`.

use std::sync::Arc;

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray, StringViewArray};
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
    SplitFields::build(config(v))
}

/// `id` (int), `line` (text), `v` (text view).
fn batch() -> RecordBatch {
    let id: ArrayRef = Arc::new(Int64Array::from(vec![1, 2, 3, 4]));
    let line: ArrayRef = Arc::new(StringArray::from(vec![
        Some("a;1;31/01/2024;extra"),
        Some("b;;"),
        None,
        Some("c"),
    ]));
    let v: ArrayRef = Arc::new(StringViewArray::from(vec!["x-y", "z", "", "p-q"]));
    RecordBatch::try_from_iter([("id", id), ("line", line), ("v", v)]).expect("batch")
}

/// Column `name` of `b` as text.
fn col(b: &RecordBatch, name: &str) -> Vec<String> {
    let c = b.column_by_name(name).expect("column");
    let opts = FormatOptions::default().with_null("null");
    let f = ArrayFormatter::try_new(c.as_ref(), &opts).expect("formatter");
    (0..b.num_rows()).map(|r| f.value(r).to_string()).collect()
}

/// Field names of `b`.
fn names(b: &RecordBatch) -> Vec<String> {
    b.schema()
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect()
}

/// Runs `config` over [`batch`].
async fn run(config: serde_json::Value) -> Result<RecordBatch, Diagnostic> {
    let node = build(config).expect("build");
    Ok(collect(node, vec![batch()]).await?.remove(0))
}

/// Parts land in place of the field, typed; missing/empty parts are null.
#[tokio::test]
async fn splits_into_typed_fields() {
    let b = run(json!({ "field": "line", "separator": ";", "into": [
        { "name": "code" },
        { "name": "qty", "type": "integer" },
        { "name": "day", "type": "date", "format": { "mask": "%d/%m/%Y" } }
    ] }))
    .await
    .expect("run");
    assert_eq!(names(&b), ["id", "code", "qty", "day", "v"]);
    assert_eq!(col(&b, "code"), ["a", "b", "null", "c"]);
    assert_eq!(col(&b, "qty"), ["1", "null", "null", "null"]);
    assert_eq!(col(&b, "day"), ["2024-01-31", "null", "null", "null"]);
    assert_eq!(b.schema().field(2).data_type(), &DataType::Int64);
    assert_eq!(b.schema().field(3).data_type(), &DataType::Date32);
}

/// `keep` leaves the field; text views stay views; multi-char separators.
#[tokio::test]
async fn keeps_field_and_views() {
    let b = run(json!({ "field": "v", "separator": "-", "keep": true,
        "into": [{ "name": "l" }, { "name": "r" }] }))
    .await
    .expect("run");
    assert_eq!(names(&b), ["id", "line", "v", "l", "r"]);
    assert_eq!(col(&b, "l"), ["x", "z", "null", "p"]);
    assert_eq!(col(&b, "r"), ["y", "null", "null", "q"]);
    assert_eq!(b.schema().field(3).data_type(), &DataType::Utf8View);
    let b = run(
        json!({ "field": "line", "separator": ";1;", "into": [{ "name": "h" }, { "name": "t" }] }),
    )
    .await
    .expect("run");
    assert_eq!(col(&b, "t"), ["31/01/2024;extra", "null", "null", "null"]);
}

/// Parts not fitting their type go down the error link.
#[tokio::test]
async fn bad_parts_rejected() {
    let node = build(json!({ "field": "line", "separator": ";",
        "into": [{ "name": "code", "type": "integer" }] }))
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
    assert_eq!(col(&ok, "id"), ["3"]);
    let bad = err_rx.try_recv().expect("rejected");
    assert_eq!(col(&bad, "id"), ["1", "2", "4"]);
    assert_eq!(col(&bad, ERROR_CODE), ["bad_value"; 3]);
    assert_eq!(col(&bad, ERROR_FIELD), ["code"; 3]);
}

/// Mistakes found once the incoming fields are known.
#[tokio::test]
async fn field_mistakes() {
    let fail = |c| async move {
        let d = run(c).await.expect_err("fails");
        d.location.path.map(|p| p.to_string()).unwrap_or_default()
    };
    let one = |n: &str| json!([{ "name": n }]);
    assert_eq!(
        fail(json!({ "field": "nope", "separator": ";", "into": one("a") })).await,
        "field"
    );
    assert_eq!(
        fail(json!({ "field": "id", "separator": ";", "into": one("a") })).await,
        "field"
    );
    assert_eq!(
        fail(json!({ "field": "line", "separator": ";", "into": one("v") })).await,
        "into[0].name"
    );
    assert_eq!(
        fail(json!({ "field": "line", "separator": ";", "keep": true, "into": one("line") })).await,
        "into[0].name"
    );
    assert_eq!(
        fail(json!({ "field": "line", "separator": ";",
            "into": [{ "name": "a", "type": "date", "format": { "mask": "%Q" } }] }))
        .await,
        "into[0].format.mask"
    );
    run(json!({ "field": "line", "separator": ";", "into": one("line") }))
        .await
        .expect("reusing the split field's own name is fine");
}

/// Config mistakes are caught before any record is read.
#[test]
fn config_mistakes() {
    let path = |v: serde_json::Value| {
        let d = build(v).err().expect("invalid");
        d.location.path.map(|p| p.to_string()).unwrap_or_default()
    };
    let one = json!([{ "name": "a" }]);
    assert_eq!(
        path(json!({ "field": "", "separator": ";", "into": one })),
        "field"
    );
    assert_eq!(
        path(json!({ "field": "f", "separator": "", "into": one })),
        "separator"
    );
    assert_eq!(
        path(json!({ "field": "f", "separator": ";", "into": [] })),
        "into"
    );
    assert_eq!(
        path(json!({ "field": "f", "separator": ";", "into": [{ "name": " " }] })),
        "into[0].name"
    );
    assert_eq!(
        path(json!({ "field": "f", "separator": ";", "into": [{ "name": "a" }, { "name": "a" }] })),
        "into[1].name"
    );
}

/// Downstream that stops listening ends the node quietly.
#[tokio::test]
async fn stops_when_downstream_closes() {
    let node =
        build(json!({ "field": "v", "separator": "-", "into": [{ "name": "l" }] })).expect("build");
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
    let node = build(json!({ "field": "line", "separator": ";", "into": [
        { "name": "code" },
        { "name": "qty", "type": "integer" },
        { "name": "day", "type": "date", "format": { "mask": "%d/%m/%Y" } }
    ] }))
    .expect("build");
    crate::nodes::testing::replans(node, batch()).await;
}
