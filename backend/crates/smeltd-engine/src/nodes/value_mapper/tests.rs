//! Tests of `value_mapper`.

use std::sync::Arc;

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray, StringViewArray};
use arrow_cast::display::{ArrayFormatter, FormatOptions};
use serde_json::json;
use smeltd_core::Diagnostic;

use super::*;
use crate::nodes::testing::{collect, config, io};

/// Builds from JSON.
fn build(v: serde_json::Value) -> Result<Box<dyn Node>, Diagnostic> {
    ValueMapper::build(config(v))
}

/// Config path of a build error.
fn problem(v: serde_json::Value) -> String {
    let d = build(v).err().expect("invalid");
    d.location.path.map(|p| p.to_string()).unwrap_or_default()
}

/// `s` (text), `n` (int), `v` (text view).
fn batch() -> RecordBatch {
    let s: ArrayRef = Arc::new(StringArray::from(vec![
        Some("M"),
        Some("F"),
        None,
        Some("x"),
        Some(""),
    ]));
    let n: ArrayRef = Arc::new(Int64Array::from(vec![1, 2, 3, 4, 5]));
    let v: ArrayRef = Arc::new(StringViewArray::from(vec![
        Some("M"),
        None,
        Some("F"),
        Some("M"),
        Some("q"),
    ]));
    RecordBatch::try_from_iter([("s", s), ("n", n), ("v", v)]).expect("batch")
}

/// Column `name` of `b` as text.
fn col(b: &RecordBatch, name: &str) -> Vec<String> {
    let c = b.column_by_name(name).expect("column");
    let opts = FormatOptions::default().with_null("null");
    let f = ArrayFormatter::try_new(c.as_ref(), &opts).expect("formatter");
    (0..b.num_rows()).map(|r| f.value(r).to_string()).collect()
}

/// Runs `config` over [`batch`].
async fn run(config: serde_json::Value) -> RecordBatch {
    let node = build(config).expect("build");
    collect(node, vec![batch()]).await.expect("run").remove(0)
}

/// The usual pairs: `M`/`F`.
fn sexes() -> serde_json::Value {
    json!([{ "from": "M", "to": "male" }, { "from": "F", "to": "female" }])
}

/// Unmatched values stay as they are; nulls stay null.
#[tokio::test]
async fn maps_in_place() {
    let b = run(json!({ "field": "s", "map": sexes() })).await;
    assert_eq!(col(&b, "s"), ["male", "female", "null", "x", ""]);
    assert_eq!(col(&b, "n"), ["1", "2", "3", "4", "5"]);
}

/// `default` replaces unmatched values, `null_to` replaces nulls, `out`
/// keeps the source.
#[tokio::test]
async fn default_null_and_out() {
    let b = run(json!({
        "field": "v", "out": "sex", "map": sexes(), "default": "other", "null_to": "unknown"
    }))
    .await;
    assert_eq!(
        col(&b, "sex"),
        ["male", "unknown", "female", "male", "other"]
    );
    assert_eq!(col(&b, "v"), ["M", "null", "F", "M", "q"]);
    let b = run(json!({ "field": "s", "map": sexes(), "null_to": "?" })).await;
    assert_eq!(col(&b, "s"), ["male", "female", "?", "x", ""]);
    let b = run(json!({ "field": "s", "map": [{ "from": "", "to": "blank" }], "default": "set" }))
        .await;
    assert_eq!(col(&b, "s"), ["set", "set", "null", "set", "blank"]);
}

/// Field mistakes show up with the first records.
#[tokio::test]
async fn field_mistakes() {
    let at = |c: serde_json::Value| async move {
        let node = build(c).expect("build");
        let d = collect(node, vec![batch()]).await.expect_err("fails");
        d.location.path.map(|p| p.to_string()).unwrap_or_default()
    };
    assert_eq!(
        at(json!({ "field": "nope", "map": sexes() })).await,
        "field"
    );
    assert_eq!(at(json!({ "field": "n", "map": sexes() })).await, "field");
    assert_eq!(
        at(json!({ "field": "s", "out": "n", "map": sexes() })).await,
        "out"
    );
}

/// Config mistakes are caught before any record is read.
#[test]
fn config_mistakes() {
    assert_eq!(problem(json!({ "field": "s", "map": [] })), "map");
    assert_eq!(problem(json!({ "field": "", "map": sexes() })), "field");
    assert_eq!(
        problem(json!({ "field": "s", "out": " ", "map": sexes() })),
        "out"
    );
    assert_eq!(
        problem(json!({ "field": "s", "map": [
            { "from": "M", "to": "a" }, { "from": "M", "to": "b" }
        ] })),
        "map[1].from"
    );
}

/// Downstream that stops listening ends the node quietly.
#[tokio::test]
async fn stops_when_downstream_closes() {
    let node = build(json!({ "field": "s", "map": sexes() })).expect("build");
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
    let node = build(json!({ "field": "s", "map": sexes() })).expect("build");
    crate::nodes::testing::replans(node, batch()).await;
}
