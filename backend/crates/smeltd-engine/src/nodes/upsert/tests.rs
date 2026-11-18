//! Tests of `upsert` against a real PostgreSQL server.

use std::sync::Arc;

use arrow_array::cast::AsArray as _;
use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use arrow_schema::{Field, Schema};
use serde_json::{Value, json};
use smeltd_spec::Movement;

use super::*;
use crate::nodes::postgres::testdb::{self, table, target};
use crate::nodes::testing::{collect, config, io};
use crate::pipeline::{ERROR_CODE, Output};

/// `id` integers and `name` texts.
fn people(ids: &[Option<i64>], names: &[Option<&str>]) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", arrow_schema::DataType::Int64, true),
        Field::new("name", arrow_schema::DataType::Utf8, true),
    ]));
    let columns: Vec<ArrayRef> = vec![
        Arc::new(Int64Array::from(ids.to_vec())),
        Arc::new(StringArray::from(names.to_vec())),
    ];
    RecordBatch::try_new(schema, columns).expect("batch")
}

/// Upserts `input` with `config`, returning what went on.
async fn upsert(v: Value, input: Vec<RecordBatch>) -> Result<Vec<RecordBatch>, Diagnostic> {
    collect(Upsert::build(config(v)).expect("build"), input).await
}

/// Keyed by `id`, with `extra` keys.
fn by_id(t: &str, extra: Value) -> Value {
    let mut v = target(t, extra);
    v["keys"] = json!([{ "name": "id" }]);
    v
}

/// The rows of `t` as `id:name:note`, by id.
async fn rows(t: &str) -> Vec<String> {
    testdb::texts(&format!(
        "SELECT concat_ws(':', id, coalesce(name, 'NULL'), note) FROM {t} ORDER BY id"
    ))
    .await
}

/// A valid config pointing at nothing; for build checks only.
fn offline(extra: Value) -> Value {
    let mut v = json!({ "host": "db", "database": "d", "user": "u", "password": "pw-7f3a",
        "table": "t", "keys": [{ "name": "id" }] });
    if let Value::Object(m) = extra {
        for (k, x) in m {
            v[k] = x;
        }
    }
    v
}

/// New keys are inserted, known keys updated; the last record of a key
/// wins; unwritten columns keep their value or take their default.
#[tokio::test]
async fn inserts_and_updates() {
    table(
        "up_basic",
        "id int4 PRIMARY KEY, name text, note text DEFAULT 'd'",
        "INSERT INTO up_basic VALUES (1, 'old', 'keep'), (2, 'two', 'x');",
    )
    .await;
    let a = people(&[Some(1), Some(3)], &[Some("one"), Some("first")]);
    let b = people(&[Some(3)], &[None]);
    let out = upsert(by_id("up_basic", json!({})), vec![a.clone(), b.clone()])
        .await
        .expect("upsert");
    assert_eq!(out, [a.clone(), b]);
    assert!(Arc::ptr_eq(out[0].column(0), a.column(0)));
    assert_eq!(
        rows("up_basic").await,
        ["1:one:keep", "2:two:x", "3:NULL:d"]
    );
}

/// `update: false` only inserts keys the table lacks.
#[tokio::test]
async fn insert_only() {
    table(
        "up_insert",
        "id int8, name text, note text DEFAULT 'd'",
        "INSERT INTO up_insert VALUES (1, 'old', 'n');",
    )
    .await;
    upsert(
        by_id("up_insert", json!({ "update": false })),
        vec![people(&[Some(1), Some(2)], &[Some("new"), Some("b")])],
    )
    .await
    .expect("upsert");
    assert_eq!(rows("up_insert").await, ["1:old:n", "2:b:d"]);
}

/// Listed fields go to their columns; keys can be renamed too; other
/// incoming fields are ignored.
#[tokio::test]
async fn listed_fields_and_columns() {
    table(
        "up_listed",
        "key int2, label text, note text DEFAULT 'd', id int4, name text",
        "INSERT INTO up_listed (key, label) VALUES (5, 'x');",
    )
    .await;
    let v = target(
        "up_listed",
        json!({ "keys": [{ "name": "id", "column": "key" }],
                "fields": [{ "name": "name", "column": "label" }] }),
    );
    upsert(
        v,
        vec![people(&[Some(5), Some(6)], &[Some("five"), Some("six")])],
    )
    .await
    .expect("upsert");
    assert_eq!(
        testdb::texts(
            "SELECT concat_ws(':', key, label, note, coalesce(id, 0)) FROM up_listed ORDER BY key"
        )
        .await,
        ["5:five:d:0", "6:six:d:0"]
    );
}

/// A record with an empty key goes down the error link as `null_key`;
/// the rest are applied.
#[tokio::test]
async fn null_keys_are_rejected() {
    table("up_null", "id int8, name text, note text", "").await;
    let node = Upsert::build(config(by_id("up_null", json!({})))).expect("build");
    let (tx, rx) = async_channel::bounded(1);
    tx.try_send(people(&[None, Some(2)], &[Some("a"), Some("b")]))
        .expect("fits");
    drop(tx);
    let (mut nio, out) = io(Some(rx));
    let mut output = Output::new(Movement::Copy, Arc::default());
    let (err_tx, err_rx) = async_channel::bounded(2);
    output.connect_error(vec![err_tx]);
    nio.output = output;
    drop(out);
    node.run(nio).await.expect("runs");
    let bad = err_rx.try_recv().expect("rejected");
    let code = bad
        .column_by_name(ERROR_CODE)
        .expect("code")
        .as_string::<i32>();
    assert_eq!(code.value(0), "null_key");
    assert_eq!(bad.num_rows(), 1);
    assert_eq!(testdb::texts("SELECT id::text FROM up_null").await, ["2"]);
    let d = upsert(by_id("up_null", json!({})), vec![people(&[None], &[None])])
        .await
        .expect_err("no link");
    assert!(d.summary.contains("The key is empty"), "{}", d.summary);
}

/// No records change nothing; a refused record undoes the whole run.
#[tokio::test]
async fn empty_and_refused_runs() {
    table(
        "up_atomic",
        "id int8 PRIMARY KEY, name text NOT NULL, note text",
        "INSERT INTO up_atomic VALUES (1, 'a', 'n');",
    )
    .await;
    assert!(
        upsert(by_id("up_atomic", json!({})), vec![])
            .await
            .expect("empty")
            .is_empty()
    );
    let d = upsert(
        by_id("up_atomic", json!({})),
        vec![people(&[Some(1), Some(2)], &[Some("b"), None])],
    )
    .await
    .expect_err("not null");
    assert_eq!(d.summary, "Writing to table \"up_atomic\" failed.");
    assert_eq!(rows("up_atomic").await, ["1:a:n"]);
    let d = upsert(
        by_id("up_nothing", json!({})),
        vec![people(&[Some(1)], &[None])],
    )
    .await
    .expect_err("no table");
    assert_eq!(
        d.summary,
        "Reading the columns of table \"up_nothing\" failed."
    );
}

/// Config problems are found at build, pointed at their key; the
/// password never shows in `Debug`.
#[test]
fn checks_config() {
    let err = |extra: Value| Upsert::build(config(offline(extra))).err().expect("error");
    let path = |d: Diagnostic| d.location.path.map(|p| p.to_string()).unwrap_or_default();
    assert_eq!(path(err(json!({ "keys": [] }))), "keys");
    assert_eq!(path(err(json!({ "table": " " }))), "table");
    assert_eq!(path(err(json!({ "host": "" }))), "host");
    assert_eq!(
        path(err(json!({ "fields": [{ "name": "n", "column": "id" }] }))),
        "fields[0].column"
    );
    assert!(Upsert::build(config(offline(json!({ "update": false })))).is_ok());
    let c: UpsertConfig = config(offline(json!({})));
    assert!(c.update);
    let text = format!("{c:?}");
    assert!(
        !text.contains("pw-7f3a") && text.contains("\"***\""),
        "{text}"
    );
}
