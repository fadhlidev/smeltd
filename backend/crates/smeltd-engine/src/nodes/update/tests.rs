//! Tests of `update` against a real PostgreSQL server.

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

/// Runs `update` with `v` on `input`, returning what went on.
async fn update(v: Value, input: Vec<RecordBatch>) -> Result<Vec<RecordBatch>, Diagnostic> {
    collect(Update::build(config(v)).expect("build"), input).await
}

/// Matched rows are updated (last record of a key wins); unknown keys
/// are skipped; records go on unchanged.
#[tokio::test]
async fn updates_matched_rows() {
    table(
        "ud_basic",
        "id int8, name text, note text DEFAULT 'd'",
        "INSERT INTO ud_basic VALUES (1, 'a', 'k'), (2, 'b', 'k');",
    )
    .await;
    let input = people(
        &[Some(2), Some(9), Some(2)],
        &[Some("x"), Some("z"), Some("y")],
    );
    let out = update(by_id("ud_basic", json!({})), vec![input.clone()])
        .await
        .expect("update");
    assert_eq!(out, std::slice::from_ref(&input));
    assert_eq!(rows("ud_basic").await, ["1:a", "2:y"]);
    assert_eq!(
        testdb::texts("SELECT string_agg(note, ',') FROM ud_basic").await,
        ["k,k"]
    );
}

/// With `missing: fail`, a key matching no row fails the run and nothing
/// changes; listed fields go to their columns.
#[tokio::test]
async fn missing_keys_can_fail() {
    table(
        "ud_missing",
        "id int8, name text, label text",
        "INSERT INTO ud_missing VALUES (1, 'a', 'l');",
    )
    .await;
    let v = by_id(
        "ud_missing",
        json!({ "missing": "fail", "fields": [{ "name": "name", "column": "label" }] }),
    );
    let d = update(
        v.clone(),
        vec![people(&[Some(1), Some(7), Some(8)], &[Some("x"); 3])],
    )
    .await
    .expect_err("missing");
    assert_eq!(
        d.summary,
        "2 keys match no row in table \"ud_missing\"; nothing was changed."
    );
    assert_eq!(path(&d), "missing");
    let d = update(v.clone(), vec![people(&[Some(7)], &[None])])
        .await
        .expect_err("missing");
    assert!(
        d.summary.starts_with("1 key matches no row"),
        "{}",
        d.summary
    );
    update(v, vec![people(&[Some(1)], &[Some("new")])])
        .await
        .expect("update");
    assert_eq!(
        testdb::texts("SELECT concat_ws(':', id, name, label) FROM ud_missing").await,
        ["1:a:new"]
    );
}

/// Records carrying only the keys leave nothing to update.
#[tokio::test]
async fn keys_only_fails() {
    table("ud_keys", "id int8, name text", "").await;
    let one = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)])),
        vec![Arc::new(Int64Array::from(vec![1])) as ArrayRef],
    )
    .expect("batch");
    let d = update(by_id("ud_keys", json!({})), vec![one])
        .await
        .expect_err("nothing to update");
    assert!(
        d.summary.starts_with("There is nothing to update"),
        "{}",
        d.summary
    );
    assert!(
        update(by_id("ud_keys", json!({})), vec![])
            .await
            .expect("empty")
            .is_empty()
    );
}

/// Config problems are found at build, pointed at their key; the
/// password never shows in `Debug`.
#[test]
fn checks_config() {
    let err = |extra: Value| Update::build(config(offline(extra))).err().expect("error");
    assert_eq!(path(&err(json!({ "keys": [] }))), "keys");
    assert_eq!(path(&err(json!({ "schema": "" }))), "schema");
    assert_eq!(path(&err(json!({ "fields": [] }))), "fields");
    let bad: Result<UpdateConfig, _> =
        serde_json::from_value(offline(json!({ "missing": "maybe" })));
    assert!(bad.is_err());
    let c: UpdateConfig = config(offline(json!({})));
    assert_eq!(c.missing, Missing::Ignore);
    let text = format!("{c:?}");
    assert!(
        !text.contains("pw-7f3a") && text.contains("\"***\""),
        "{text}"
    );
}
