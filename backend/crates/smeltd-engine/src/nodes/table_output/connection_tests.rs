//! Tests of `table_output` with a `connection`: config checks, and writing
//! into a real SQLite database file.

use std::sync::Arc;

use arrow_array::{
    ArrayRef, BinaryArray, BooleanArray, Date32Array, Decimal128Array, Float64Array, Int64Array,
    RecordBatch, StringArray, TimestampMicrosecondArray,
};
use serde_json::{Value, json};

use super::tests::{build, path, people, plain, write};
use crate::nodes::testservers::{LiteFile, Server, texts};
use crate::pipeline::BATCH_ROWS;
use crate::types;

/// A config writing to `table` of `server`, with `extra` keys.
pub(super) fn to(server: &Server, table: &str, extra: Value) -> Value {
    let mut v = json!({ "connection": server.connection, "table": table });
    if let Value::Object(m) = extra {
        for (k, x) in m {
            v[k] = x;
        }
    }
    v
}

/// Login keys can't come with a connection; without one they are needed.
#[test]
fn connection_or_login() {
    for key in ["host", "port", "database", "user", "password", "sslmode"] {
        let mut v = json!({ "connection": "shop", "table": "t" });
        v[key] = if key == "port" {
            json!(1)
        } else {
            json!("prefer")
        };
        let d = build(v).err().expect("build error");
        assert!(
            d.summary.contains("with \"connection\""),
            "{key}: {}",
            d.summary
        );
        assert_eq!(path(&d), key);
    }
    let d = build(json!({ "database": "d", "user": "u", "table": "t" }))
        .err()
        .expect("no host");
    assert!(d.summary.contains("\"host\" is missing"), "{}", d.summary);
    assert_eq!(path(&d), "host");
    assert!(build(json!({ "connection": "shop", "table": "t" })).is_ok());
}

/// The config's `Debug` shows the connection but not its password.
#[test]
fn debug_hides_connection_password() {
    let c: super::TableOutputConfig = serde_json::from_value(json!({
        "connection": { "type": "mysql", "host": "h", "database": "d", "password": "pw-19b" },
        "table": "t",
    }))
    .expect("config");
    let text = format!("{c:?}");
    assert!(!text.contains("pw-19b"), "{text}");
    assert!(text.contains("Mysql"), "{text}");
}

/// A connection only named can't be opened outside a project.
#[tokio::test]
async fn named_connection_needs_a_project() {
    let d = write(
        json!({ "connection": "shop", "table": "t" }),
        vec![people(&[1], &[None])],
    )
    .await
    .expect_err("not read");
    assert!(d.summary.contains("wasn't read"), "{}", d.summary);
}

/// Every smeltd type lands in its SQLite column, and the records go on.
#[tokio::test]
async fn writes_every_type_to_sqlite() {
    let lite = LiteFile::new(
        "to",
        "types",
        "CREATE TABLE t (i BIGINT, f DOUBLE, d DECIMAL(10,2), b BOOLEAN, s TEXT,
            dt DATE, ts DATETIME, bin BLOB, j TEXT)",
    )
    .await;
    let dec = Decimal128Array::from(vec![Some(1_234_500_000_000), None])
        .with_precision_and_scale(types::DECIMAL_PRECISION, types::DEFAULT_SCALE)
        .expect("decimal");
    let ts = TimestampMicrosecondArray::from(vec![Some(1_700_000_000_123_456), None])
        .with_timezone(types::TIMESTAMP_TZ);
    let input = plain(vec![
        (
            "i",
            Arc::new(Int64Array::from(vec![Some(7), None])) as ArrayRef,
        ),
        ("f", Arc::new(Float64Array::from(vec![Some(1.5), None]))),
        ("d", Arc::new(dec)),
        ("b", Arc::new(BooleanArray::from(vec![Some(true), None]))),
        ("s", Arc::new(StringArray::from(vec![Some("hé"), None]))),
        ("dt", Arc::new(Date32Array::from(vec![Some(19_000), None]))),
        ("ts", Arc::new(ts)),
        (
            "bin",
            Arc::new(BinaryArray::from(vec![Some(&b"\x00\x01"[..]), None])),
        ),
        (
            "j",
            Arc::new(StringArray::from(vec![Some("{\"a\":1}"), None])),
        ),
    ]);
    let out = write(to(&lite.server, "t", json!({})), vec![input])
        .await
        .expect("written");
    assert_eq!(out.iter().map(RecordBatch::num_rows).sum::<usize>(), 2);
    let got = texts(
        &lite.server,
        "SELECT i || '|' || f || '|' || d || '|' || b || '|' || s || '|' || dt || '|' || ts
            || '|' || hex(bin) || '|' || j FROM t WHERE i IS NOT NULL",
    )
    .await;
    assert_eq!(
        got,
        ["7|1.5|123.45|1|hé|2022-01-08|2023-11-14 22:13:20.123456|0001|{\"a\":1}"]
    );
    let nulls = texts(
        &lite.server,
        "SELECT CAST(count(*) AS TEXT) FROM t WHERE i IS NULL AND f IS NULL AND d IS NULL
            AND b IS NULL AND s IS NULL AND dt IS NULL AND ts IS NULL AND bin IS NULL",
    )
    .await;
    assert_eq!(nulls, ["1"]);
}

/// More values than SQLite binds in one statement are split over several,
/// and `fields` sends a field to a column of another name.
#[tokio::test]
async fn writes_many_rows_and_renames() {
    let lite = LiteFile::new("to", "many", "CREATE TABLE t (id BIGINT, label TEXT)").await;
    let n = BATCH_ROWS * 3 + 7;
    let ids: Vec<i64> = (0..i64::try_from(n).expect("fits")).collect();
    let names: Vec<Option<&str>> = (0..n).map(|_| Some("x")).collect();
    let input: Vec<RecordBatch> = ids
        .chunks(BATCH_ROWS)
        .zip(names.chunks(BATCH_ROWS))
        .map(|(i, s)| people(i, s))
        .collect();
    let cfg = to(
        &lite.server,
        "t",
        json!({ "fields": [{ "name": "id" }, { "name": "name", "column": "label" }] }),
    );
    write(cfg, input).await.expect("written");
    let got = texts(
        &lite.server,
        "SELECT count(*) || '/' || sum(id) || '/' || min(label) FROM t",
    )
    .await;
    let sum: usize = (0..n).sum();
    assert_eq!(got, [format!("{n}/{sum}/x")]);
}

/// `truncate` empties the table first; a failing run leaves the table as
/// it was, truncate included.
#[tokio::test]
async fn truncates_and_rolls_back() {
    let lite = LiteFile::new(
        "to",
        "rollback",
        "CREATE TABLE t (id BIGINT NOT NULL, name TEXT); INSERT INTO t VALUES (1, 'old');",
    )
    .await;
    let cfg = to(&lite.server, "t", json!({ "truncate": true }));
    let bad = people(&[2], &[Some("new")]);
    let nulls = plain(vec![
        (
            "id",
            Arc::new(Int64Array::from(vec![None::<i64>])) as ArrayRef,
        ),
        ("name", Arc::new(StringArray::from(vec![Some("x")]))),
    ]);
    let d = write(cfg.clone(), vec![bad.clone(), nulls])
        .await
        .expect_err("not null");
    assert!(
        d.summary.contains("Writing to table \"t\""),
        "{}",
        d.summary
    );
    assert_eq!(path(&d), "table");
    assert_eq!(texts(&lite.server, "SELECT name FROM t").await, ["old"]);
    write(cfg, vec![bad]).await.expect("written");
    assert_eq!(texts(&lite.server, "SELECT name FROM t").await, ["new"]);
}

/// A value that doesn't convert to its column is rejected, not written;
/// without an error link the node fails and writes nothing.
#[tokio::test]
async fn rejects_values_that_dont_convert() {
    let lite = LiteFile::new("to", "reject", "CREATE TABLE t (id BIGINT, name TEXT)").await;
    let input = plain(vec![
        (
            "id",
            Arc::new(StringArray::from(vec![Some("1"), Some("x")])) as ArrayRef,
        ),
        (
            "name",
            Arc::new(StringArray::from(vec![Some("a"), Some("b")])),
        ),
    ]);
    let d = write(to(&lite.server, "t", json!({})), vec![input])
        .await
        .expect_err("bad value");
    assert!(
        d.summary.contains("bad_value") || d.summary.contains("error link"),
        "{}",
        d.summary
    );
    assert_eq!(
        texts(&lite.server, "SELECT CAST(count(*) AS TEXT) FROM t").await,
        ["0"]
    );
}

/// A missing table or column fails at `table` / the field, naming it.
#[tokio::test]
async fn missing_table_or_column() {
    let lite = LiteFile::new("to", "missing", "CREATE TABLE t (id BIGINT)").await;
    let d = write(
        to(&lite.server, "nope", json!({})),
        vec![people(&[1], &[None])],
    )
    .await
    .expect_err("no table");
    assert!(d.summary.contains("nope"), "{}", d.summary);
    assert_eq!(path(&d), "table");
    let d = write(
        to(&lite.server, "t", json!({})),
        vec![people(&[1], &[None])],
    )
    .await
    .expect_err("no column");
    assert!(d.summary.contains("no column \"name\""), "{}", d.summary);
}

/// No incoming records: nothing happens, not even a connect.
#[tokio::test]
async fn nothing_to_write() {
    let lite = LiteFile::new("to", "empty", "CREATE TABLE t (id BIGINT)").await;
    let out = write(to(&lite.server, "t", json!({})), Vec::new())
        .await
        .expect("nothing");
    assert!(out.is_empty());
}
