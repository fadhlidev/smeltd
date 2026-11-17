//! Tests of `concat_fields`.

use std::sync::Arc;

use arrow_array::{
    ArrayRef, BinaryArray, Date32Array, Int64Array, RecordBatch, StringArray, StringViewArray,
};
use arrow_cast::display::{ArrayFormatter, FormatOptions};
use serde_json::json;
use smeltd_core::Diagnostic;

use super::*;
use crate::nodes::testing::{collect, config, io};

/// Builds from JSON.
fn build(v: serde_json::Value) -> Result<Box<dyn Node>, Diagnostic> {
    ConcatFields::build(config(v))
}

/// `a` (text), `b` (text view), `n` (int), `d` (date), `x` (binary).
fn batch() -> RecordBatch {
    let a: ArrayRef = Arc::new(StringArray::from(vec![Some("Ada"), None, None]));
    let b: ArrayRef = Arc::new(StringViewArray::from(vec![
        Some("Lovelace"),
        Some("Turing"),
        None,
    ]));
    let n: ArrayRef = Arc::new(Int64Array::from(vec![Some(1), Some(2), None]));
    let d: ArrayRef = Arc::new(Date32Array::from(vec![0, 1, 2]));
    let x: ArrayRef = Arc::new(BinaryArray::from(vec![b"1".as_ref(), b"2", b"3"]));
    RecordBatch::try_from_iter([("a", a), ("b", b), ("n", n), ("d", d), ("x", x)]).expect("batch")
}

/// Column `name` of `b` as text.
fn col(b: &RecordBatch, name: &str) -> Vec<String> {
    let c = b.column_by_name(name).expect("column");
    let opts = FormatOptions::default().with_null("null");
    let f = ArrayFormatter::try_new(c.as_ref(), &opts).expect("formatter");
    (0..b.num_rows()).map(|r| f.value(r).to_string()).collect()
}

/// Runs `config` over [`batch`].
async fn run(config: serde_json::Value) -> Result<RecordBatch, Diagnostic> {
    let node = build(config).expect("build");
    Ok(collect(node, vec![batch()]).await?.remove(0))
}

/// Joins with the separator; nulls are skipped with their separator.
#[tokio::test]
async fn joins_skipping_nulls() {
    let b = run(json!({ "target": "full", "fields": ["a", "b", "n"], "separator": " " }))
        .await
        .expect("run");
    assert_eq!(col(&b, "full"), ["Ada Lovelace 1", "Turing 2", ""]);
    assert_eq!(b.num_columns(), 6);
    assert_eq!(b.schema().field(5).data_type(), &DataType::Utf8);
}

/// No separator by default; dates are written as dates; repeats allowed.
#[tokio::test]
async fn defaults_and_other_types() {
    let b = run(json!({ "target": "k", "fields": ["d", "n", "n"] }))
        .await
        .expect("run");
    assert_eq!(col(&b, "k"), ["1970-01-0111", "1970-01-0222", "1970-01-03"]);
}

/// Field mistakes show up with the first records.
#[tokio::test]
async fn field_mistakes() {
    let path = |d: Diagnostic| d.location.path.map(|p| p.to_string()).unwrap_or_default();
    let d = run(json!({ "target": "k", "fields": ["a", "nope"] }))
        .await
        .expect_err("fails");
    assert_eq!(path(d), "fields[1]");
    let d = run(json!({ "target": "k", "fields": ["x"] }))
        .await
        .expect_err("fails");
    assert_eq!(path(d.clone()), "fields[0]");
    assert!(
        d.summary.contains("can't be written as text"),
        "{}",
        d.summary
    );
    let d = run(json!({ "target": "a", "fields": ["b"] }))
        .await
        .expect_err("fails");
    assert_eq!(path(d), "target");
}

/// Config mistakes are caught before any record is read.
#[test]
fn config_mistakes() {
    let path = |v: serde_json::Value| {
        let d = build(v).err().expect("invalid");
        d.location.path.map(|p| p.to_string()).unwrap_or_default()
    };
    assert_eq!(path(json!({ "target": " ", "fields": ["a"] })), "target");
    assert_eq!(path(json!({ "target": "k", "fields": [] })), "fields");
    assert_eq!(
        path(json!({ "target": "k", "fields": ["a", ""] })),
        "fields[1]"
    );
}

/// Downstream that stops listening ends the node quietly.
#[tokio::test]
async fn stops_when_downstream_closes() {
    let node = build(json!({ "target": "k", "fields": ["a"] })).expect("build");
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
    let node = build(json!({ "target": "full", "fields": ["a", "b", "n"], "separator": " " }))
        .expect("build");
    crate::nodes::testing::replans(node, batch()).await;
}
