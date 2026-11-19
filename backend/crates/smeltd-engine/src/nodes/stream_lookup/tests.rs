//! Tests of the `stream_lookup` node.

use std::sync::Arc;

use arrow_array::{Array, ArrayRef, Int64Array, RecordBatch, StringArray};
use serde_json::json;

use super::*;
use crate::nodes::testing::config;
use crate::pipeline::run_detached_info;

/// Batch with an integer field `k` and a text field `t` named as given.
fn batch(k: &str, ks: &[Option<i64>], t: &str, ts: &[&str]) -> RecordBatch {
    let a: ArrayRef = Arc::new(Int64Array::from(ks.to_vec()));
    let b: ArrayRef = Arc::new(StringArray::from(ts.to_vec()));
    RecordBatch::try_from_iter([(k, a), (t, b)]).expect("batch")
}

/// Customers: id 1 twice (first wins), 2, and a null id.
fn customers() -> Vec<RecordBatch> {
    vec![
        batch("id", &[Some(1), Some(2)], "name", &["ann", "bob"]),
        batch("id", &[Some(1), None], "name", &["late", "nul"]),
    ]
}

/// Orders: customers 2, 9 (unknown), 1, null.
fn orders() -> Vec<RecordBatch> {
    vec![batch(
        "cust",
        &[Some(2), Some(9), Some(1), None],
        "o",
        &["a", "b", "c", "d"],
    )]
}

/// Looks up `main` in `lookup` with `cfg`.
async fn looked(
    cfg: serde_json::Value,
    main: Vec<RecordBatch>,
    lookup: Vec<RecordBatch>,
) -> Result<crate::pipeline::Detached, Diagnostic> {
    let node = StreamLookup::build(config(cfg))?;
    run_detached_info(node, Some(main), vec![(LOOKUP, lookup)], &[]).await
}

/// Base config: `cust` against `id`, adding `name` as `customer`.
fn cfg(missing: &str) -> serde_json::Value {
    json!({ "keys": [{ "name": "cust", "lookup": "id" }],
            "values": [{ "field": "name", "name": "customer" }], "missing": missing })
}

/// Text column `name` of `b` as options.
fn texts(b: &RecordBatch, name: &str) -> Vec<Option<String>> {
    let c = b.column_by_name(name).expect("field");
    let c = c.as_any().downcast_ref::<StringArray>().expect("utf8");
    c.iter().map(|v| v.map(str::to_owned)).collect()
}

/// `keep` adds the first match's values, null when none or the key is null.
#[tokio::test]
async fn keeps_and_adds_values() {
    let d = looked(cfg("keep"), orders(), customers())
        .await
        .expect("runs");
    assert_eq!(d.batches.len(), 1);
    let b = &d.batches[0];
    assert_eq!(b.schema().field(2).name(), "customer");
    assert_eq!(
        texts(b, "customer"),
        [Some("bob".into()), None, Some("ann".into()), None]
    );
    assert_eq!(texts(b, "o").len(), 4);
}

/// `drop` leaves unmatched records out; `reject` sends them to the error
/// link, and fails the node without one.
#[tokio::test]
async fn drops_or_rejects_unmatched() {
    let d = looked(cfg("drop"), orders(), customers())
        .await
        .expect("runs");
    assert_eq!(
        texts(&d.batches[0], "o"),
        [Some("a".into()), Some("c".into())]
    );
    let e = looked(cfg("reject"), orders(), customers())
        .await
        .expect_err("no error link");
    assert!(
        e.summary.contains("No lookup record matches"),
        "{}",
        e.summary
    );
}

/// Keys of the same name on both sides need no `lookup`, and records
/// across several main batches all find their match.
#[tokio::test]
async fn default_names_and_many_batches() {
    let c = json!({ "keys": [{ "name": "id" }], "values": [{ "field": "name" }] });
    let main = vec![
        batch("id", &[Some(1)], "x", &["p"]),
        batch("id", &[Some(2)], "x", &["q"]),
    ];
    let d = looked(c, main, customers()).await.expect("runs");
    assert_eq!(d.rows(), 2);
    assert_eq!(texts(&d.batches[1], "name"), [Some("bob".into())]);
}

/// No lookup records: every record is unmatched, the added field null.
#[tokio::test]
async fn empty_lookup() {
    let d = looked(cfg("keep"), orders(), vec![]).await.expect("runs");
    let b = &d.batches[0];
    assert_eq!(
        b.column_by_name("customer")
            .expect("added")
            .logical_null_count(),
        4
    );
    let d = looked(cfg("drop"), orders(), vec![]).await.expect("runs");
    assert_eq!(d.rows(), 0);
}

/// Field problems name their config path.
#[tokio::test]
async fn field_errors() {
    let path = |e: Diagnostic| e.location.path.map(|p| p.to_string());
    let c =
        json!({ "keys": [{ "name": "cust", "lookup": "idd" }], "values": [{ "field": "name" }] });
    let e = looked(c, orders(), customers())
        .await
        .expect_err("lookup key");
    assert_eq!(path(e).as_deref(), Some("keys[0].lookup"));
    let c = json!({ "keys": [{ "name": "cust", "lookup": "id" }], "values": [{ "field": "nme" }] });
    let e = looked(c, orders(), customers()).await.expect_err("value");
    assert_eq!(path(e).as_deref(), Some("values[0].field"));
    let c = json!({ "keys": [{ "name": "o", "lookup": "id" }], "values": [{ "field": "name" }] });
    let e = looked(c, orders(), customers()).await.expect_err("types");
    assert!(e.summary.contains("Convert one first"), "{}", e.summary);
    assert_eq!(path(e).as_deref(), Some("keys[0]"));
    let c = json!({ "keys": [{ "name": "cust", "lookup": "id" }], "values": [{ "field": "name", "name": "o" }] });
    let e = looked(c, orders(), customers()).await.expect_err("clash");
    assert_eq!(path(e).as_deref(), Some("values[0]"));
    let mixed = vec![customers().remove(0), batch("id", &[Some(3)], "nm", &["x"])];
    let e = looked(cfg("keep"), orders(), mixed)
        .await
        .expect_err("changed");
    assert!(e.summary.contains("changed their fields"), "{}", e.summary);
}

/// Config mistakes are caught at build time.
#[test]
fn config_errors() {
    let path = |c: serde_json::Value| {
        StreamLookup::build(config(c))
            .err()
            .expect("bad config")
            .location
            .path
            .map(|p| p.to_string())
    };
    assert_eq!(
        path(json!({ "keys": [], "values": [] })).as_deref(),
        Some("keys")
    );
    assert_eq!(
        path(json!({ "keys": [{ "name": "a" }], "values": [{ "field": "x" }, { "field": "y", "name": "x" }] }))
            .as_deref(),
        Some("values[1]")
    );
}
