//! Tests of `synchronize_after_merge`.

use std::sync::Arc;

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use serde_json::json;

use super::*;
use crate::nodes::testing::config;
use crate::nodes::testservers::{LiteFile, texts};
use crate::pipeline::{run_detached, run_detached_rejecting};

/// Builds a `synchronize_after_merge` node from JSON.
fn build(v: serde_json::Value) -> Result<Box<dyn Node>, Diagnostic> {
    SynchronizeAfterMerge::build(config(v))
}

/// Batch with `id`, `name`, and `flag`.
fn flagged(rows: &[(Option<i64>, Option<&str>, Option<&str>)]) -> RecordBatch {
    let ids: ArrayRef = Arc::new(Int64Array::from(
        rows.iter().map(|r| r.0).collect::<Vec<_>>(),
    ));
    let names: ArrayRef = Arc::new(StringArray::from(
        rows.iter().map(|r| r.1).collect::<Vec<_>>(),
    ));
    let flags: ArrayRef = Arc::new(StringArray::from(
        rows.iter().map(|r| r.2).collect::<Vec<_>>(),
    ));
    RecordBatch::try_from_iter([("id", ids), ("name", names), ("flag", flags)]).expect("batch")
}

/// Applies insert, update, delete, and ignore in one transaction against SQLite.
#[tokio::test]
async fn applies_insert_update_delete_and_ignore() {
    let lite = LiteFile::new(
        "sync",
        "apply",
        "CREATE TABLE customers (id INTEGER PRIMARY KEY, name TEXT);
         INSERT INTO customers VALUES (1, 'ann'), (2, 'bob'), (3, 'cy');",
    )
    .await;
    let node = build(json!({
        "connection": lite.server.connection,
        "table": "customers",
        "keys": [{ "name": "id" }],
    }))
    .expect("build");
    let input = vec![flagged(&[
        (Some(1), Some("ann"), Some("identical")),
        (Some(2), Some("BOB"), Some("changed")),
        (Some(3), Some("cy"), Some("deleted")),
        (Some(4), Some("dan"), Some("new")),
    ])];
    let d = run_detached(node, Some(input), &[]).await.expect("runs");
    assert_eq!(d.rows(), 4);
    let rows = texts(
        &lite.server,
        "SELECT CAST(id AS TEXT) || ':' || name FROM customers ORDER BY id",
    )
    .await;
    assert_eq!(rows, ["1:ann", "2:BOB", "4:dan"]);
}

/// Routes unknown flags, null keys, and DB constraint errors to the error link.
#[tokio::test]
async fn rejects_bad_operations_and_null_keys() {
    let lite = LiteFile::new(
        "sync",
        "reject",
        "CREATE TABLE customers (id INTEGER PRIMARY KEY, name TEXT);
         INSERT INTO customers VALUES (1, 'ann');",
    )
    .await;
    let node = build(json!({
        "connection": lite.server.connection,
        "table": "customers",
        "keys": [{ "name": "id" }],
    }))
    .expect("build");
    let input = vec![flagged(&[
        (Some(2), Some("bob"), Some("new")),
        (None, Some("x"), Some("changed")),
        (Some(1), Some("dup"), Some("new")),
        (Some(3), Some("z"), Some("mystery")),
    ])];
    let d = run_detached_rejecting(node, Some(input), Vec::new(), &[])
        .await
        .expect("runs with error link");
    assert_eq!((d.records_out, d.records_error), (1, 3));
}

/// Config validation: distinct flag values, non-empty keys, password redaction, unknown keys.
#[test]
fn checks_config() {
    let c: SynchronizeAfterMergeConfig = config(json!({
        "host": "h", "database": "d", "user": "u", "password": "secret",
        "table": "t", "keys": [{ "name": "id" }]
    }));
    assert!(!format!("{c:?}").contains("secret"));

    assert!(
        build(json!({
            "host": "h", "database": "d", "user": "u", "table": "t", "keys": []
        }))
        .is_err()
    );
    assert!(
        build(json!({
            "host": "h", "database": "d", "user": "u", "table": "t",
            "keys": [{ "name": "id" }], "insert_value": "x", "update_value": "x"
        }))
        .is_err()
    );
    assert!(
        serde_json::from_value::<SynchronizeAfterMergeConfig>(json!({
            "host": "h", "database": "d", "user": "u", "table": "t",
            "keys": [{ "name": "id" }], "nope": 1
        }))
        .is_err()
    );
}
