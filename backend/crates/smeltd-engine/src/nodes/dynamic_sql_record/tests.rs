//! Tests of `dynamic_sql_record`.

use std::sync::Arc;

use arrow_array::{Array, ArrayRef, Int64Array, RecordBatch, StringArray};
use arrow_schema::DataType;
use serde_json::json;

use super::*;
use crate::nodes::testing::{collect, config};
use crate::nodes::testservers::LiteFile;
use crate::pipeline::run_detached_rejecting;

/// Builds a `dynamic_sql_record` node from JSON.
fn build(v: serde_json::Value) -> Result<Box<dyn Node>, Diagnostic> {
    DynamicSqlRecord::build(config(v))
}

/// Batch with integer `id` and text `q`.
fn queries(rows: &[(i64, Option<&str>)]) -> RecordBatch {
    let ids: ArrayRef = Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.0)));
    let qs: ArrayRef = Arc::new(StringArray::from(
        rows.iter().map(|r| r.1).collect::<Vec<_>>(),
    ));
    RecordBatch::try_from_iter([("id", ids), ("q", qs)]).expect("batch")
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

/// Runs distinct SQL per record, supports `outer`, `template_sql`, `limit`, and `prefix`.
#[tokio::test]
async fn runs_dynamic_queries_with_outer_and_limit() {
    let lite = LiteFile::new(
        "dynsql",
        "basic",
        "CREATE TABLE items (k INTEGER, name TEXT);
         INSERT INTO items VALUES (1, 'a'), (1, 'b'), (2, 'c');",
    )
    .await;
    let node = build(json!({
        "connection": lite.server.connection,
        "sql_field": "q",
        "template_sql": "SELECT name FROM items WHERE 1 = 0",
        "outer": true,
        "limit": 1,
        "prefix": "r_",
    }))
    .expect("build");
    let input = vec![queries(&[
        (1, Some("SELECT name FROM items WHERE k = 1 ORDER BY name")),
        (2, Some("SELECT name FROM items WHERE k = 99")),
        (3, None),
        (4, Some("SELECT name FROM items WHERE k = 2")),
    ])];
    let out = collect(node, input).await.expect("runs");
    assert_eq!(
        rows(&out),
        [
            "id=1,q=SELECT name FROM items WHERE k = 1 ORDER BY name,r_name=a",
            "id=2,q=SELECT name FROM items WHERE k = 99,r_name=-",
            "id=3,q=-,r_name=-",
            "id=4,q=SELECT name FROM items WHERE k = 2,r_name=c",
        ]
    );
}

/// Routes bad SQL, empty SQL (when outer=false), and schema-mismatched queries to the error link.
#[tokio::test]
async fn rejects_bad_sql_and_schema_mismatch() {
    let lite = LiteFile::new(
        "dynsql",
        "reject",
        "CREATE TABLE items (k INTEGER, name TEXT);
         INSERT INTO items VALUES (1, 'a');",
    )
    .await;
    let node = build(json!({
        "connection": lite.server.connection,
        "sql_field": "q",
    }))
    .expect("build");
    let input = vec![queries(&[
        (1, Some("SELECT name FROM items WHERE k = 1")),
        (2, Some("SELECT * FROM no_such_table")),
        (3, None),
        (4, Some("SELECT k, name FROM items WHERE k = 1")),
    ])];
    let d = run_detached_rejecting(node, Some(input), Vec::new(), &[])
        .await
        .expect("runs with error link");
    assert_eq!(d.records_out, 1);
    assert_eq!(d.records_error, 3);
}

/// Non-string `sql_field` fails with a clear message at `sql_field`.
#[tokio::test]
async fn rejects_non_string_sql_field() {
    let lite = LiteFile::new("dynsql", "badtype", "CREATE TABLE t (x INTEGER)").await;
    let node = build(json!({
        "connection": lite.server.connection,
        "sql_field": "id",
    }))
    .expect("build");
    let err = collect(node, vec![queries(&[(1, Some("SELECT 1"))])])
        .await
        .expect_err("non-string");
    assert_eq!(err.location.path, Some(KeyPath::root().key("sql_field")));
}

/// Config validation: blank sql_field, blank template_sql, limit 0, empty prefix, unknown keys.
#[test]
fn checks_config() {
    let c: DynamicSqlRecordConfig = config(json!({
        "host": "h", "database": "d", "user": "u", "password": "secret",
        "sql_field": "q"
    }));
    assert!(!format!("{c:?}").contains("secret"));

    for (cfg, at) in [
        (
            json!({ "host": "h", "database": "d", "user": "u", "sql_field": " " }),
            KeyPath::root().key("sql_field"),
        ),
        (
            json!({ "host": "h", "database": "d", "user": "u", "sql_field": "q", "template_sql": " " }),
            KeyPath::root().key("template_sql"),
        ),
        (
            json!({ "host": "h", "database": "d", "user": "u", "sql_field": "q", "limit": 0 }),
            KeyPath::root().key("limit"),
        ),
        (
            json!({ "host": "h", "database": "d", "user": "u", "sql_field": "q", "prefix": "" }),
            KeyPath::root().key("prefix"),
        ),
    ] {
        let e = build(cfg).err().expect("refused");
        assert_eq!(e.location.path, Some(at), "{e:?}");
    }
    assert!(
        serde_json::from_value::<DynamicSqlRecordConfig>(json!({
            "host": "h", "database": "d", "user": "u", "sql_field": "q", "nope": 1
        }))
        .is_err()
    );
}
