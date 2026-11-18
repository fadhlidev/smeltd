//! Tests of `delete` against a real PostgreSQL server.

use std::sync::Arc;

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use serde_json::{Value, json};

use super::*;
use crate::nodes::postgres::testdb::{self, table, target};
use crate::nodes::testing::{collect, config};

/// `id` integers and `name` texts.
fn people(ids: &[Option<i64>], names: &[Option<&str>]) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("name", DataType::Utf8, true),
    ]));
    let columns: Vec<ArrayRef> = vec![
        Arc::new(Int64Array::from(ids.to_vec())),
        Arc::new(StringArray::from(names.to_vec())),
    ];
    RecordBatch::try_new(schema, columns).expect("batch")
}

/// Keyed by `id`, with `extra` keys.
fn by_id(t: &str, extra: Value) -> Value {
    let mut v = target(t, extra);
    v["keys"] = json!([{ "name": "id" }]);
    v
}

/// The rows of `t` as `id:name`, by id.
async fn rows(t: &str) -> Vec<String> {
    testdb::texts(&format!(
        "SELECT concat_ws(':', id, coalesce(name, 'NULL')) FROM {t} ORDER BY id"
    ))
    .await
}

/// A valid config pointing at nothing, plus `extra`; for build checks.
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

/// Key path of a diagnostic, as text.
fn path(d: &Diagnostic) -> String {
    d.location
        .path
        .as_ref()
        .map(ToString::to_string)
        .unwrap_or_default()
}

/// Runs `delete` with `v` on `input`, returning what went on.
async fn delete(v: Value, input: Vec<RecordBatch>) -> Result<Vec<RecordBatch>, Diagnostic> {
    collect(Delete::build(config(v)).expect("build"), input).await
}

/// Rows matched by a key are deleted, every one of them; other fields and
/// unknown keys are ignored; text keys convert to the column's type.
#[tokio::test]
async fn deletes_matched_rows() {
    table(
        "dl_basic",
        "id int4, name text",
        "INSERT INTO dl_basic VALUES (1, 'a'), (2, 'b'), (2, 'b2'), (3, 'c');",
    )
    .await;
    let input = people(&[Some(2), Some(9), Some(2)], &[Some("x"), None, None]);
    let out = delete(by_id("dl_basic", json!({})), vec![input.clone()])
        .await
        .expect("delete");
    assert_eq!(out, std::slice::from_ref(&input));
    assert_eq!(rows("dl_basic").await, ["1:a", "3:c"]);
    let text = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("code", DataType::Utf8, true)])),
        vec![Arc::new(StringArray::from(vec!["3"])) as ArrayRef],
    )
    .expect("batch");
    let v = target(
        "dl_basic",
        json!({ "keys": [{ "name": "code", "column": "id" }] }),
    );
    delete(v, vec![text]).await.expect("delete");
    assert_eq!(rows("dl_basic").await, ["1:a"]);
}

/// With `missing: fail`, a key matching no row fails the run and nothing
/// is deleted.
#[tokio::test]
async fn missing_keys_can_fail() {
    table(
        "dl_missing",
        "id int8, name text",
        "INSERT INTO dl_missing VALUES (1, 'a'), (2, 'b');",
    )
    .await;
    let d = delete(
        by_id("dl_missing", json!({ "missing": "fail" })),
        vec![people(&[Some(1), Some(5)], &[None, None])],
    )
    .await
    .expect_err("missing");
    assert_eq!(
        d.summary,
        "1 key matches no row in table \"dl_missing\"; nothing was changed."
    );
    assert_eq!(rows("dl_missing").await, ["1:a", "2:b"]);
}

/// Config problems are found at build; `fields` isn't a key of delete;
/// the password never shows in `Debug`.
#[test]
fn checks_config() {
    let err = |extra: Value| Delete::build(config(offline(extra))).err().expect("error");
    assert_eq!(
        path(&err(json!({ "keys": [{ "name": "id", "column": "" }] }))),
        "keys[0].column"
    );
    assert_eq!(path(&err(json!({ "port": 0 }))), "port");
    let bad: Result<DeleteConfig, _> =
        serde_json::from_value(offline(json!({ "fields": [{ "name": "n" }] })));
    assert!(bad.is_err());
    let c: DeleteConfig = config(offline(json!({ "missing": "fail" })));
    assert_eq!(c.missing, Missing::Fail);
    let text = format!("{c:?}");
    assert!(
        !text.contains("pw-7f3a") && text.contains("\"***\""),
        "{text}"
    );
}
