//! Tests of `database_join`.

use std::sync::Arc;

use arrow_array::{Array, ArrayRef, Int64Array, RecordBatch, StringArray};
use arrow_schema::DataType;
use serde_json::json;

use super::*;
use crate::nodes::testing::{collect, config};
use crate::nodes::testservers::LiteFile;
use crate::pipeline::run_detached;

/// Builds a `database_join` node from JSON.
fn build(v: serde_json::Value) -> Result<Box<dyn Node>, Diagnostic> {
    DatabaseJoin::build(config(v))
}

/// Batch with integer `order_id` and text `customer`.
fn orders(rows: &[(Option<i64>, Option<&str>)]) -> RecordBatch {
    let ids: ArrayRef = Arc::new(Int64Array::from(
        rows.iter().map(|r| r.0).collect::<Vec<_>>(),
    ));
    let names: ArrayRef = Arc::new(StringArray::from(
        rows.iter().map(|r| r.1).collect::<Vec<_>>(),
    ));
    RecordBatch::try_from_iter([("order_id", ids), ("customer", names)]).expect("batch")
}

/// Formats output batches as `col=val,...` lines (`-` for null).
fn rows(out: &[RecordBatch]) -> Vec<String> {
    let mut all = Vec::new();
    for b in out {
        let cols: Vec<(String, StringArray)> = b
            .schema()
            .fields()
            .iter()
            .zip(b.columns())
            .map(|(f, c)| {
                let c = arrow_cast::cast(c, &DataType::Utf8).expect("text");
                let c = c
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .expect("utf8")
                    .clone();
                (f.name().clone(), c)
            })
            .collect();
        for i in 0..b.num_rows() {
            let line: Vec<String> = cols
                .iter()
                .map(|(n, c)| format!("{n}={}", if c.is_valid(i) { c.value(i) } else { "-" }))
                .collect();
            all.push(line.join(","));
        }
    }
    all
}

/// Inner join expands 1-to-N matches, skips unmatched records and null keys.
#[tokio::test]
async fn inner_join_expands_matches() {
    let lite = LiteFile::new(
        "dbjoin",
        "inner",
        "CREATE TABLE items (order_id INTEGER, sku TEXT, qty INTEGER);
         INSERT INTO items VALUES (1, 'A', 2), (1, 'B', 5), (3, 'C', 1);",
    )
    .await;
    let node = build(json!({
        "connection": lite.server.connection,
        "sql": "SELECT sku, qty FROM items WHERE order_id = ? ORDER BY sku",
        "params": [{ "name": "order_id" }],
    }))
    .expect("build");
    let input = vec![orders(&[
        (Some(1), Some("ann")),
        (Some(2), Some("bob")),
        (None, Some("nil")),
        (Some(3), Some("cy")),
    ])];
    let out = collect(node, input).await.expect("runs");
    assert_eq!(
        rows(&out),
        [
            "order_id=1,customer=ann,sku=A,qty=2",
            "order_id=1,customer=ann,sku=B,qty=5",
            "order_id=3,customer=cy,sku=C,qty=1",
        ]
    );
}

/// Outer join keeps unmatched records with null query columns, including when
/// nothing matches at all; `limit` caps rows per record; `prefix` avoids clashes.
#[tokio::test]
async fn outer_limit_and_prefix() {
    let lite = LiteFile::new(
        "dbjoin",
        "outer",
        "CREATE TABLE items (order_id INTEGER, sku TEXT);
         INSERT INTO items VALUES (1, 'A'), (1, 'B'), (1, 'C');",
    )
    .await;
    let node = build(json!({
        "connection": lite.server.connection,
        "sql": "SELECT order_id, sku FROM items WHERE order_id = ? ORDER BY sku",
        "params": [{ "name": "order_id" }],
        "outer": true,
        "limit": 2,
        "prefix": "item_",
    }))
    .expect("build");
    let input = vec![orders(&[(Some(1), Some("ann")), (Some(99), Some("bob"))])];
    let out = collect(node, input).await.expect("runs");
    assert_eq!(
        rows(&out),
        [
            "order_id=1,customer=ann,item_order_id=1,item_sku=A",
            "order_id=1,customer=ann,item_order_id=1,item_sku=B",
            "order_id=99,customer=bob,item_order_id=-,item_sku=-",
        ]
    );
}

/// Clashing column names fail with advice to use `prefix` or alias.
#[tokio::test]
async fn rejects_clashing_column_names() {
    let lite = LiteFile::new(
        "dbjoin",
        "clash",
        "CREATE TABLE items (order_id INTEGER, sku TEXT);
         INSERT INTO items VALUES (1, 'A');",
    )
    .await;
    let node = build(json!({
        "connection": lite.server.connection,
        "sql": "SELECT order_id, sku FROM items WHERE order_id = ?",
        "params": [{ "name": "order_id" }],
    }))
    .expect("build");
    let err = collect(node, vec![orders(&[(Some(1), Some("ann"))])])
        .await
        .expect_err("clash");
    assert!(err.summary.contains("order_id"), "{err:?}");
    assert!(err.summary.contains("prefix"), "{err:?}");
}

/// Parameter count mismatch and missing incoming field fail clearly.
#[tokio::test]
async fn rejects_param_mismatches() {
    let lite = LiteFile::new("dbjoin", "params", "CREATE TABLE items (order_id INTEGER)").await;
    let node = build(json!({
        "connection": lite.server.connection,
        "sql": "SELECT order_id FROM items WHERE order_id = ? AND order_id > ?",
        "params": [{ "name": "order_id" }],
    }))
    .expect("build");
    let err = collect(node, vec![orders(&[(Some(1), None)])])
        .await
        .expect_err("wrong param count");
    assert!(err.summary.contains("2 parameter(s)"), "{err:?}");

    let node = build(json!({
        "connection": lite.server.connection,
        "sql": "SELECT order_id AS oid FROM items WHERE order_id = ?",
        "params": [{ "name": "missing_field" }],
    }))
    .expect("build");
    let err = collect(node, vec![orders(&[(Some(1), None)])])
        .await
        .expect_err("missing field");
    assert!(err.summary.contains("missing_field"), "{err:?}");
}

/// Works with no parameters (cross-like lookup) and empty input.
#[tokio::test]
async fn no_params_and_empty_input() {
    let lite = LiteFile::new(
        "dbjoin",
        "noparam",
        "CREATE TABLE cfg (tag TEXT); INSERT INTO cfg VALUES ('v1');",
    )
    .await;
    let cfg = json!({
        "connection": lite.server.connection,
        "sql": "SELECT tag FROM cfg",
    });
    let empty = run_detached(build(cfg.clone()).expect("build"), Some(vec![]), &[])
        .await
        .expect("empty");
    assert_eq!(empty.rows(), 0);

    let out = collect(
        build(cfg).expect("build"),
        vec![orders(&[(Some(1), Some("ann"))])],
    )
    .await
    .expect("runs");
    assert_eq!(rows(&out), ["order_id=1,customer=ann,tag=v1"]);
}

/// Config validation: blank SQL, blank param name, zero limit, empty prefix,
/// unknown keys, and password redaction in Debug.
#[test]
fn checks_config() {
    let base = json!({
        "host": "localhost", "database": "d", "user": "u", "password": "secret",
        "sql": "SELECT 1"
    });
    let c: DatabaseJoinConfig = config(base);
    assert!(!format!("{c:?}").contains("secret"));

    for (cfg, at) in [
        (
            json!({ "host": "h", "database": "d", "user": "u", "sql": "  " }),
            KeyPath::root().key("sql"),
        ),
        (
            json!({ "host": "h", "database": "d", "user": "u", "sql": "SELECT 1", "params": [{ "name": " " }] }),
            KeyPath::root().key("params").index(0).key("name"),
        ),
        (
            json!({ "host": "h", "database": "d", "user": "u", "sql": "SELECT 1", "limit": 0 }),
            KeyPath::root().key("limit"),
        ),
        (
            json!({ "host": "h", "database": "d", "user": "u", "sql": "SELECT 1", "prefix": "" }),
            KeyPath::root().key("prefix"),
        ),
    ] {
        let e = build(cfg).err().expect("refused");
        assert_eq!(e.location.path, Some(at), "{e:?}");
    }
    assert!(
        serde_json::from_value::<DatabaseJoinConfig>(json!({
            "host": "h", "database": "d", "user": "u", "sql": "SELECT 1", "nope": 1
        }))
        .is_err()
    );
}
