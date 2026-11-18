//! Tests of `database_lookup` against a real PostgreSQL server.

use std::sync::Arc;

use arrow_array::cast::AsArray as _;
use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use serde_json::{Value, json};
use smeltd_spec::Movement;

use super::*;
use crate::nodes::postgres::testdb::{table, target};
use crate::nodes::testing::{collect, config, io, replans};
use crate::pipeline::{ERROR_CODE, Output};

/// Fills `lk_people` (once per test that asks; same content each time).
async fn people_table(name: &str) {
    table(
        name,
        "id int4, region text, name text, born date, score numeric(6, 2), tags jsonb",
        &format!(
            "INSERT INTO {name} VALUES
             (1, 'n', 'Ann', '1990-01-02', 1.5, '[1]'),
             (2, 'n', 'Bob', NULL, NULL, NULL),
             (2, 's', 'Bea', NULL, 7, NULL),
             (3, 's', 'Cy', '2000-12-31', -2.25, '{{\"a\": 1}}'),
             (3, 's', 'Al', NULL, NULL, NULL);"
        ),
    )
    .await;
}

/// Records with integer `id` and text `region`.
fn keys(ids: &[Option<i64>], regions: &[Option<&str>]) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("region", DataType::Utf8, true),
    ]));
    let columns: Vec<ArrayRef> = vec![
        Arc::new(Int64Array::from(ids.to_vec())),
        Arc::new(StringArray::from(regions.to_vec())),
    ];
    RecordBatch::try_new(schema, columns).expect("batch")
}

/// Config looking up `t` by `id`, adding `name`, plus `extra`.
fn by_id(t: &str, extra: Value) -> Value {
    let mut v = target(
        t,
        json!({ "keys": [{ "name": "id" }], "values": [{ "column": "name" }] }),
    );
    if let Value::Object(m) = extra {
        for (k, x) in m {
            v[k] = x;
        }
    }
    v
}

/// Runs the lookup with `v` on `input`.
async fn lookup(v: Value, input: Vec<RecordBatch>) -> Result<Vec<RecordBatch>, Diagnostic> {
    collect(DatabaseLookup::build(config(v)).expect("build"), input).await
}

/// Text values of field `name` of `b` (`-` for null).
fn texts(b: &RecordBatch, name: &str) -> Vec<String> {
    let c =
        arrow_cast::cast(b.column_by_name(name).expect("field"), &DataType::Utf8).expect("cast");
    c.as_string::<i32>()
        .iter()
        .map(|v| v.unwrap_or("-").to_owned())
        .collect()
}

/// Every key column must match; added fields are typed like
/// `table_input`'s and renamed; unmatched records keep null values; the
/// incoming fields go on untouched.
#[tokio::test]
async fn adds_values_of_matched_rows() {
    people_table("lk_basic").await;
    let input = keys(
        &[Some(2), Some(9), None, Some(1), Some(3)],
        &[Some("s"), Some("n"), Some("n"), Some("x"), Some("s")],
    );
    let v = target(
        "lk_basic",
        json!({
        "keys": [{ "name": "id" }, { "name": "region" }],
        "values": [{ "column": "name", "name": "who" }, { "column": "born" },
                   { "column": "score" }, { "column": "tags" }],
        "multiple": "first" }),
    );
    let out = lookup(v, vec![input.clone()]).await.expect("lookup");
    assert_eq!(out.len(), 1);
    let b = &out[0];
    assert!(Arc::ptr_eq(b.column(0), input.column(0)));
    assert_eq!(texts(b, "who"), ["Bea", "-", "-", "-", "Al"]);
    assert_eq!(texts(b, "born"), ["-", "-", "-", "-", "-"]);
    assert_eq!(texts(b, "score"), ["7.0000000000", "-", "-", "-", "-"]);
    assert_eq!(
        b.schema()
            .field_with_name("born")
            .expect("born")
            .data_type(),
        &DataType::Date32
    );
    let one = lookup(
        by_id(
            "lk_basic",
            json!({ "values": [{ "column": "born" }, { "column": "tags" }] }),
        ),
        vec![keys(&[Some(3), Some(1)], &[None, None])],
    )
    .await
    .expect("lookup");
    assert_eq!(texts(&one[0], "born"), ["2000-12-31", "1990-01-02"]);
    assert_eq!(texts(&one[0], "tags"), ["{\"a\": 1}", "[1]"]);
}

/// With several rows, `first` takes the lowest values in `values` order;
/// `fail` fails the node naming the record.
#[tokio::test]
async fn several_rows() {
    people_table("lk_many").await;
    let out = lookup(
        by_id("lk_many", json!({})),
        vec![keys(&[Some(3), Some(2)], &[None, None])],
    )
    .await
    .expect("first");
    assert_eq!(texts(&out[0], "name"), ["Al", "Bea"]);
    let d = lookup(
        by_id("lk_many", json!({ "multiple": "fail" })),
        vec![keys(&[Some(1), Some(2)], &[None, None])],
    )
    .await
    .expect_err("fail");
    assert_eq!(
        d.summary,
        "Several rows of table \"lk_many\" match the key of record 2 of a batch."
    );
    assert_eq!(d.location.path.expect("path").to_string(), "multiple");
}

/// `missing: drop` leaves unmatched records out; `reject` sends them down
/// the error link as `not_found`, or fails without one. A key that doesn't
/// convert to the column's type is `bad_value`.
#[tokio::test]
async fn unmatched_records() {
    people_table("lk_missing").await;
    let out = lookup(
        by_id("lk_missing", json!({ "missing": "drop" })),
        vec![keys(&[Some(9), Some(1), None], &[None, None, None])],
    )
    .await
    .expect("drop");
    assert_eq!(texts(&out[0], "id"), ["1"]);
    let all_gone = lookup(
        by_id("lk_missing", json!({ "missing": "drop" })),
        vec![keys(&[Some(9)], &[None])],
    )
    .await
    .expect("drop");
    assert!(all_gone.is_empty());
    let d = lookup(
        by_id("lk_missing", json!({ "missing": "reject" })),
        vec![keys(&[Some(9)], &[None])],
    )
    .await
    .expect_err("no link");
    assert!(
        d.summary
            .contains("No row of table \"lk_missing\" matches the key."),
        "{}",
        d.summary
    );

    let text = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("id", DataType::Utf8, true)])),
        vec![Arc::new(StringArray::from(vec!["x", "1", "77"])) as ArrayRef],
    )
    .expect("batch");
    let node = DatabaseLookup::build(config(by_id("lk_missing", json!({ "missing": "reject" }))))
        .expect("build");
    let (tx, rx) = async_channel::bounded(1);
    tx.try_send(text).expect("fits");
    drop(tx);
    let (mut nio, out) = io(Some(rx));
    let (out_tx, out_rx) = async_channel::bounded(4);
    let (err_tx, err_rx) = async_channel::bounded(4);
    let mut output = Output::new(Movement::Copy, Arc::default());
    output.connect(None, out_tx);
    output.connect_error(vec![err_tx]);
    nio.output = output;
    drop(out);
    node.run(nio).await.expect("runs");
    let sent = out_rx.try_recv().expect("sent");
    assert_eq!(texts(&sent, "name"), ["Ann"]);
    let codes: Vec<String> = std::iter::from_fn(|| err_rx.try_recv().ok())
        .flat_map(|b| texts(&b, ERROR_CODE))
        .collect();
    assert_eq!(codes, ["bad_value", "not_found"]);
}

/// The connection and its key table serve every batch; no input sends
/// nothing; new incoming fields get a new plan.
#[tokio::test]
async fn many_batches_and_replans() {
    people_table("lk_batches").await;
    let out = lookup(
        by_id("lk_batches", json!({})),
        vec![
            keys(&[Some(1)], &[None]),
            keys(&[Some(3), Some(9)], &[None, None]),
        ],
    )
    .await
    .expect("lookup");
    assert_eq!(
        out.iter()
            .flat_map(|b| texts(b, "name"))
            .collect::<Vec<_>>(),
        ["Ann", "Al", "-"]
    );
    assert!(
        lookup(by_id("lk_batches", json!({})), vec![])
            .await
            .expect("empty")
            .is_empty()
    );
    let node = DatabaseLookup::build(config(by_id("lk_batches", json!({})))).expect("build");
    replans(node, keys(&[Some(1), Some(2)], &[None, None])).await;
}

/// Downstream that stops listening ends the node quietly.
#[tokio::test]
async fn stops_when_downstream_closes() {
    people_table("lk_stop").await;
    let node = DatabaseLookup::build(config(by_id("lk_stop", json!({})))).expect("build");
    let (tx, rx) = async_channel::bounded(2);
    tx.try_send(keys(&[Some(1)], &[None])).expect("fits");
    tx.try_send(keys(&[Some(2)], &[None])).expect("fits");
    drop(tx);
    let (nio, out) = io(Some(rx));
    drop(out);
    node.run(nio).await.expect("quiet");
}

/// Problems found once connected point at their key.
#[tokio::test]
async fn bad_tables_and_fields() {
    table("lk_bad", "id int4, gap interval, name text", "").await;
    let path = |d: &Diagnostic| {
        d.location
            .path
            .as_ref()
            .map(ToString::to_string)
            .unwrap_or_default()
    };
    let batch = || keys(&[Some(1)], &[None]);
    let cases = [
        (
            by_id("lk_bad", json!({ "values": [{ "column": "nmae" }] })),
            "values[0].column",
            "Table \"lk_bad\" has no column \"nmae\". Did you mean \"name\"?",
        ),
        (
            by_id(
                "lk_bad",
                json!({ "keys": [{ "name": "id", "column": "idd" }] }),
            ),
            "keys[0].column",
            "Table \"lk_bad\" has no column \"idd\". Did you mean \"id\"?",
        ),
        (
            by_id("lk_bad", json!({ "values": [{ "column": "gap" }] })),
            "values[0].column",
            "Column \"gap\" has the type interval, which can't be read.",
        ),
        (
            by_id(
                "lk_bad",
                json!({ "values": [{ "column": "name", "name": "region" }] }),
            ),
            "values[0].name",
            "The records already have a field \"region\". Give the added one another \"name\".",
        ),
        (
            by_id(
                "lk_bad",
                json!({ "keys": [{ "name": "nope", "column": "id" }] }),
            ),
            "keys[0].name",
            "The records have no field \"nope\".",
        ),
        (
            by_id("lk_nothing", json!({})),
            "table",
            "Reading the columns of table \"lk_nothing\" failed.",
        ),
    ];
    for (v, at, want) in cases {
        let d = lookup(v, vec![batch()]).await.expect_err(want);
        assert_eq!((d.summary.as_str(), path(&d).as_str()), (want, at));
    }
}

/// Config problems are found at build; the password never shows in
/// `Debug`.
#[test]
fn checks_config() {
    let offline = |extra: Value| {
        let mut v = json!({ "host": "db", "database": "d", "user": "u", "password": "pw-7f3a",
            "table": "t", "keys": [{ "name": "id" }], "values": [{ "column": "name" }] });
        if let Value::Object(m) = extra {
            for (k, x) in m {
                v[k] = x;
            }
        }
        v
    };
    let err = |extra: Value| {
        DatabaseLookup::build(config(offline(extra)))
            .err()
            .expect("error")
    };
    let path = |d: Diagnostic| d.location.path.map(|p| p.to_string()).unwrap_or_default();
    assert_eq!(path(err(json!({ "keys": [] }))), "keys");
    assert_eq!(path(err(json!({ "values": [] }))), "values");
    assert_eq!(
        path(err(json!({ "values": [{ "column": " " }] }))),
        "values[0].column"
    );
    assert_eq!(
        path(err(json!({ "values": [{ "column": "a", "name": "" }] }))),
        "values[0].name"
    );
    let twice = err(json!({ "values": [{ "column": "a", "name": "x" }, { "column": "x" }] }));
    assert_eq!(
        twice.summary,
        "Field \"x\" is added twice. Give one of them another \"name\"."
    );
    assert_eq!(path(twice), "values[1].name");
    assert_eq!(
        path(err(json!({ "keys": [{ "name": "" }] }))),
        "keys[0].name"
    );
    assert_eq!(path(err(json!({ "table": "" }))), "table");
    assert_eq!(path(err(json!({ "user": "" }))), "user");
    let c: DatabaseLookupConfig = config(offline(json!({})));
    assert_eq!((c.missing, c.multiple), (Missing::Keep, Multiple::First));
    let text = format!("{c:?}");
    assert!(
        !text.contains("pw-7f3a") && text.contains("\"***\""),
        "{text}"
    );
    let v = ValueColumn {
        column: "c".into(),
        name: None,
    };
    assert_eq!(v.name(), "c");
}
