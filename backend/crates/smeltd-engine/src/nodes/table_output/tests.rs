//! Tests of `table_output`: config checks, binding fields to columns, and
//! writing to a real PostgreSQL server in a container.

use std::sync::Arc;

use arrow_array::{
    ArrayRef, BinaryArray, BooleanArray, Date32Array, Decimal128Array, Float64Array, Int64Array,
    RecordBatch, StringArray, TimestampMicrosecondArray,
};
use arrow_schema::{Field, Schema};
use serde_json::{Value, json};
use smeltd_core::{Diagnostic, ValueType};

use super::*;
use crate::nodes::postgres::testdb;
use crate::nodes::testing::{collect, config, replans};
use crate::pipeline::BATCH_ROWS;
use crate::types;

/// Builds from JSON.
pub(super) fn build(v: Value) -> Result<Box<dyn Node>, Diagnostic> {
    TableOutput::build(config(v))
}

/// `base` with the keys of `extra` set on it.
pub(super) fn with(mut base: Value, extra: Value) -> Value {
    if let Value::Object(m) = extra {
        for (k, x) in m {
            base[k] = x;
        }
    }
    base
}

/// A config writing to `table` on the test server, with `extra` keys.
pub(super) fn target(table: &str, extra: Value) -> Value {
    with(with(testdb::login(), json!({ "table": table })), extra)
}

/// A valid config pointing at nothing; for build checks only.
fn offline() -> Value {
    json!({ "host": "db", "database": "d", "user": "u", "password": "pw-7f3a", "table": "t" })
}

/// The error a build of `offline()` plus `extra` fails with.
fn build_err(extra: Value) -> Diagnostic {
    build(with(offline(), extra)).err().expect("build error")
}

/// Key path of a diagnostic, as text.
pub(super) fn path(d: &Diagnostic) -> String {
    d.location
        .path
        .as_ref()
        .map(ToString::to_string)
        .unwrap_or_default()
}

/// A batch of `(name, column)` pairs.
fn batch(cols: Vec<(Field, ArrayRef)>) -> RecordBatch {
    let (fields, arrays): (Vec<Field>, Vec<ArrayRef>) = cols.into_iter().unzip();
    RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).expect("batch")
}

/// A nullable field of `array`'s type.
fn f(name: &str, array: &ArrayRef) -> Field {
    Field::new(name, array.data_type().clone(), true)
}

/// A batch of plain `(name, column)` pairs.
pub(super) fn plain(cols: Vec<(&str, ArrayRef)>) -> RecordBatch {
    batch(cols.into_iter().map(|(n, a)| (f(n, &a), a)).collect())
}

/// `id` integers and `name` texts.
pub(super) fn people(ids: &[i64], names: &[Option<&str>]) -> RecordBatch {
    plain(vec![
        ("id", Arc::new(Int64Array::from(ids.to_vec())) as ArrayRef),
        ("name", Arc::new(StringArray::from(names.to_vec()))),
    ])
}

/// Creates (afresh) table `name` with the column definitions `cols`.
pub(super) async fn table(name: &str, cols: &str) {
    testdb::seed(&format!(
        "DROP TABLE IF EXISTS {name}; CREATE TABLE {name} ({cols});"
    ))
    .await;
}

/// Writes `input` with `config`, returning what went on.
pub(super) async fn write(
    config: Value,
    input: Vec<RecordBatch>,
) -> Result<Vec<RecordBatch>, Diagnostic> {
    collect(build(config).expect("build"), input).await
}

/// Blank names, an empty field list and a column written twice are refused
/// at their key; unknown keys are refused.
#[test]
fn checks_config() {
    for key in ["host", "database", "user", "table", "schema"] {
        let d = build_err(json!({ key: " " }));
        assert_eq!(d.summary, format!("\"{key}\" can't be empty."));
        assert_eq!(path(&d), key);
    }
    assert_eq!(path(&build_err(json!({ "port": 0 }))), "port");
    assert_eq!(path(&build_err(json!({ "fields": [] }))), "fields");
    assert_eq!(
        path(&build_err(json!({ "fields": [{ "name": "" }] }))),
        "fields[0].name"
    );
    let d = build_err(json!({ "fields": [{ "name": "a", "column": " " }] }));
    assert_eq!(path(&d), "fields[0].column");
    let d = build_err(json!({ "fields": [{ "name": "a" }, { "name": "b", "column": "a" }] }));
    assert_eq!(d.summary, "Column \"a\" is written twice.");
    assert_eq!(path(&d), "fields[1].column");
    let bad: Result<TableOutputConfig, _> =
        serde_json::from_value(json!({ "host": "h", "database": "d", "user": "u", "tabel": "t" }));
    assert!(bad.is_err());
    assert!(build(offline()).is_ok());
    assert!(build(with(offline(), json!({ "schema": "s", "truncate": true }))).is_ok());
}

/// The password never shows in the config's `Debug`.
#[test]
fn debug_hides_password() {
    let c: TableOutputConfig = config(offline());
    let text = format!("{c:?}");
    assert!(!text.contains("pw-7f3a"), "{text}");
    assert!(text.contains("password: Some(\"***\")"), "{text}");
}

/// Column types map to the last step to the encoder's type.
#[test]
fn maps_column_types() {
    use crate::nodes::postgres::plan::{NarrowTo, Target, kind_of};
    let target = |t: &str| kind_of(t).map(|k| k.1);
    assert_eq!(target("INT2"), Some(Target::Narrow(NarrowTo::Int16)));
    assert_eq!(target("INT4"), Some(Target::Narrow(NarrowTo::Int32)));
    assert_eq!(target("FLOAT4"), Some(Target::Narrow(NarrowTo::Float32)));
    assert_eq!(target("UUID"), Some(Target::Uuid));
    assert_eq!(target("INT8"), Some(Target::Same));
    assert_eq!(target("INTERVAL"), None);
}

/// Every incoming field lands in the column of its name; records go on
/// unchanged, unlisted columns take their default, old rows stay.
#[tokio::test]
async fn writes_every_field() {
    table("to_basic", "id int8, name text, extra text DEFAULT 'd'").await;
    testdb::seed("INSERT INTO to_basic VALUES (0, 'old', 'x')").await;
    let input = people(&[1, 2, 3], &[Some("a"), None, Some("c")]);
    let out = write(target("to_basic", json!({})), vec![input.clone()])
        .await
        .expect("write");
    assert_eq!(out, std::slice::from_ref(&input));
    assert!(Arc::ptr_eq(out[0].column(0), input.column(0)));
    assert_eq!(
        testdb::texts(
            "SELECT concat_ws(':', id, coalesce(name, 'NULL'), extra) FROM to_basic ORDER BY id"
        )
        .await,
        ["0:old:x", "1:a:d", "2:NULL:d", "3:c:d"]
    );
}

/// Every supported column type takes its smeltd type; nulls stay null.
#[tokio::test]
async fn writes_every_type() {
    table(
        "to_types",
        "i2 int2, i4 int4, i8 int8, f4 float4, f8 float8, b bool, t text, v varchar(5), \
         u uuid, j json, jb jsonb, n numeric(12, 3), d date, ts timestamp, tz timestamptz, by bytea",
    )
    .await;
    let micros = 1_709_201_472_500_000_i64; // 2024-02-29 10:11:12.5 UTC
    let ts = || -> ArrayRef {
        Arc::new(TimestampMicrosecondArray::from(vec![Some(micros), None]).with_timezone("+00:00"))
    };
    let int = |v: i64| -> ArrayRef { Arc::new(Int64Array::from(vec![Some(v), None])) };
    let float = |v: f64| -> ArrayRef { Arc::new(Float64Array::from(vec![Some(v), None])) };
    let text = |v: &str| -> ArrayRef { Arc::new(StringArray::from(vec![Some(v), None])) };
    let decimal: ArrayRef = Arc::new(
        Decimal128Array::from(vec![Some(1_234_560_000_000_i128), None])
            .with_precision_and_scale(38, 10)
            .expect("decimal"),
    );
    let mut cols: Vec<(&str, ArrayRef)> = vec![
        ("i2", int(2)),
        ("i4", int(4)),
        ("i8", int(8)),
        ("f4", float(1.5)),
        ("f8", float(2.25)),
        ("b", Arc::new(BooleanArray::from(vec![Some(true), None]))),
        ("t", text("tx")),
        ("v", text("vc")),
        ("u", text("6f1c2a3e-0b4d-4e5f-8a9b-0c1d2e3f4a5b")),
    ];
    let mut fields: Vec<(Field, ArrayRef)> = cols.drain(..).map(|(n, a)| (f(n, &a), a)).collect();
    fields.push((types::field("j", ValueType::Json, None), text("{\"a\": 1}")));
    fields.push((
        types::field("jb", ValueType::Json, None),
        text("{\"b\": [2]}"),
    ));
    for (n, a) in [
        ("n", decimal),
        (
            "d",
            Arc::new(Date32Array::from(vec![Some(19_782), None])) as ArrayRef,
        ),
        ("ts", ts()),
        ("tz", ts()),
        (
            "by",
            Arc::new(BinaryArray::from(vec![Some(&[1_u8, 2][..]), None])),
        ),
    ] {
        fields.push((f(n, &a), a));
    }
    write(target("to_types", json!({})), vec![batch(fields)])
        .await
        .expect("write");
    assert_eq!(
        testdb::texts(
            "SELECT concat_ws('|', i2, i4, i8, f4, f8, b, t, v, u, j, jb, n, d, \
             ts, tz AT TIME ZONE 'UTC', encode(by, 'hex')) FROM to_types ORDER BY i2 NULLS LAST"
        )
        .await,
        [
            "2|4|8|1.5|2.25|t|tx|vc|6f1c2a3e-0b4d-4e5f-8a9b-0c1d2e3f4a5b|{\"a\": 1}|{\"b\": [2]}\
             |123.456|2024-02-29|2024-02-29 10:11:12.5|2024-02-29 10:11:12.5|0102",
            ""
        ]
    );
}

/// `fields` picks and renames; text is converted to the column's type.
#[tokio::test]
async fn picks_renames_and_converts() {
    table("to_pick", "code int4, label text, day date").await;
    let input = plain(vec![
        ("n", Arc::new(StringArray::from(vec!["7", "8"])) as ArrayRef),
        ("skip", Arc::new(StringArray::from(vec!["x", "y"]))),
        (
            "when",
            Arc::new(StringArray::from(vec!["2024-01-02", "2024-12-31"])),
        ),
        ("name", Arc::new(StringArray::from(vec!["a", "b"]))),
    ]);
    let fields = json!([{ "name": "n", "column": "code" }, { "name": "name", "column": "label" },
                        { "name": "when", "column": "day" }]);
    write(target("to_pick", json!({ "fields": fields })), vec![input])
        .await
        .expect("write");
    assert_eq!(
        testdb::texts("SELECT concat_ws('|', code, label, day) FROM to_pick ORDER BY code").await,
        ["7|a|2024-01-02", "8|b|2024-12-31"]
    );
}

/// `truncate` empties the table first; many batches go through one copy.
#[tokio::test]
async fn truncates_and_writes_many_batches() {
    table("to_many", "id int8, name text").await;
    testdb::seed("INSERT INTO to_many VALUES (-1, 'old')").await;
    let ids: Vec<i64> = (0..i64::try_from(BATCH_ROWS).expect("rows")).collect();
    let names = vec![Some("n"); BATCH_ROWS];
    let input = vec![
        people(&ids, &names),
        people(&ids, &names),
        people(&[1], &[None]),
    ];
    write(target("to_many", json!({ "truncate": true })), input)
        .await
        .expect("write");
    let want = (2 * BATCH_ROWS + 1).to_string();
    assert_eq!(
        testdb::texts("SELECT count(*)::text FROM to_many").await,
        [want]
    );
    assert!(
        testdb::texts("SELECT name FROM to_many WHERE id = -1")
            .await
            .is_empty()
    );
}

/// A table in a named schema, mixed-case names kept as written.
#[tokio::test]
async fn writes_into_a_schema() {
    testdb::seed(
        "CREATE SCHEMA IF NOT EXISTS to_s; DROP TABLE IF EXISTS to_s.\"Mixed\";
         CREATE TABLE to_s.\"Mixed\" (\"Id\" int8);",
    )
    .await;
    let input = plain(vec![(
        "Id",
        Arc::new(Int64Array::from(vec![4])) as ArrayRef,
    )]);
    write(target("Mixed", json!({ "schema": "to_s" })), vec![input])
        .await
        .expect("write");
    assert_eq!(
        testdb::texts("SELECT \"Id\"::text FROM to_s.\"Mixed\"").await,
        ["4"]
    );
}

/// With `fields`, batches with extra fields get a new binding and write
/// the same columns.
#[tokio::test]
async fn replans_on_new_fields() {
    table("to_replan", "id int8").await;
    let node = build(target("to_replan", json!({ "fields": [{ "name": "id" }] }))).expect("build");
    replans(node, people(&[1, 2], &[None, None])).await;
    assert_eq!(
        testdb::texts("SELECT count(*)::text FROM to_replan").await,
        ["6"]
    );
}

/// No records: the table is left alone, or only emptied with `truncate`.
#[tokio::test]
async fn no_records_writes_nothing() {
    table("to_empty", "id int8").await;
    testdb::seed("INSERT INTO to_empty VALUES (1)").await;
    write(target("to_empty", json!({})), Vec::new())
        .await
        .expect("no input");
    assert_eq!(testdb::texts("SELECT id::text FROM to_empty").await, ["1"]);
    write(target("to_empty", json!({ "truncate": true })), Vec::new())
        .await
        .expect("truncate only");
    assert!(
        testdb::texts("SELECT id::text FROM to_empty")
            .await
            .is_empty()
    );
}
