//! Tests of `execute_sql_script` against a real PostgreSQL server.

use std::sync::Arc;

use arrow_array::{ArrayRef, BooleanArray, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use serde_json::{Value, json};
use smeltd_spec::Movement;

use super::*;
use crate::nodes::postgres::testdb::{login, table, texts};
use crate::nodes::testing::{collect, config, io, replans};
use crate::pipeline::{ERROR_CODE, Output};

/// Config running `sql`, plus `extra`.
fn script(sql: &str, extra: Value) -> Value {
    let mut v = login();
    v["sql"] = json!(sql);
    if let Value::Object(m) = extra {
        for (k, x) in m {
            v[k] = x;
        }
    }
    v
}

/// Runs the node with `v` on `input`.
async fn run(v: Value, input: Vec<RecordBatch>) -> Result<Vec<RecordBatch>, Diagnostic> {
    collect(ExecuteSqlScript::build(config(v)).expect("build"), input).await
}

/// Records with text `id` and `note`.
fn notes(ids: &[Option<&str>], notes: &[Option<&str>]) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, true),
        Field::new("note", DataType::Utf8, true),
    ]));
    let columns: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from(ids.to_vec())),
        Arc::new(StringArray::from(notes.to_vec())),
    ];
    RecordBatch::try_new(schema, columns).expect("batch")
}

/// Run once: every statement runs, records pass on untouched, and a node
/// without input only runs the script.
#[tokio::test]
async fn runs_once() {
    table("es_once", "n int4", "").await;
    let sql = "INSERT INTO es_once VALUES (1); INSERT INTO es_once VALUES (2)";
    let input = notes(&[Some("a")], &[None]);
    let out = run(script(sql, json!({})), vec![input.clone(), input.clone()])
        .await
        .expect("run");
    assert_eq!(out.len(), 2);
    assert!(Arc::ptr_eq(out[0].column(0), input.column(0)));
    assert!(
        run(script(sql, json!({})), vec![])
            .await
            .expect("no input")
            .is_empty()
    );
    assert_eq!(
        texts("SELECT n::text FROM es_once ORDER BY n").await,
        ["1", "1", "2", "2"]
    );
}

/// Per record without params the SQL runs once per record.
#[tokio::test]
async fn runs_per_record() {
    table("es_each", "n int4", "").await;
    let v = script(
        "INSERT INTO es_each VALUES (1)",
        json!({ "each_record": true }),
    );
    run(
        v,
        vec![notes(&[None, None], &[None, None]), notes(&[None], &[None])],
    )
    .await
    .expect("run");
    assert_eq!(texts("SELECT count(*)::text FROM es_each").await, ["3"]);
}

/// Params bind field values converted to the parameter types; empty
/// values bind as NULL; values that don't convert go down the error link
/// without running.
#[tokio::test]
async fn binds_params() {
    table(
        "es_bind",
        "i2 int2, i4 int4, i8 int8, f4 float4, f8 float8, b bool, t text, u uuid, j jsonb, \
         n numeric(8, 3), d date, ts timestamp, tz timestamptz, by bytea",
        "",
    )
    .await;
    let names = [
        "i2", "i4", "i8", "f4", "f8", "b", "t", "u", "j", "n", "d", "ts", "tz", "by",
    ];
    let fields: Vec<Field> = names
        .iter()
        .map(|n| Field::new(*n, DataType::Utf8, true))
        .collect();
    let row = |vals: [Option<&str>; 14]| -> Vec<ArrayRef> {
        vals.iter()
            .map(|v| Arc::new(StringArray::from(vec![*v])) as ArrayRef)
            .collect()
    };
    let good = row([
        Some("1"),
        Some("2"),
        Some("3"),
        Some("1.5"),
        Some("2.5"),
        Some("true"),
        Some("hi"),
        Some("67e55044-10b1-426f-9247-bb680e5fe0c8"),
        Some("{\"a\": [1]}"),
        Some("12.345"),
        Some("2024-02-29"),
        Some("2024-02-29T10:11:12Z"),
        Some("2024-02-29T10:11:12Z"),
        Some("xy"),
    ]);
    let empty = row([None; 14]);
    let bad = row([
        Some("x"),
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
    ]);
    let schema = Arc::new(Schema::new(fields));
    let batches: Vec<RecordBatch> = [good, empty, bad]
        .into_iter()
        .map(|c| RecordBatch::try_new(schema.clone(), c).expect("batch"))
        .collect();
    let all = arrow_select::concat::concat_batches(&schema, &batches).expect("concat");
    let marks: Vec<String> = (1..=14).map(|i| format!("${i}")).collect();
    let params: Vec<Value> = names.iter().map(|n| json!({ "name": n })).collect();
    let v = script(
        &format!("INSERT INTO es_bind VALUES ({})", marks.join(", ")),
        json!({ "each_record": true, "params": params }),
    );
    let node = ExecuteSqlScript::build(config(v)).expect("build");
    let (tx, rx) = async_channel::bounded(1);
    tx.try_send(all).expect("fits");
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
    assert_eq!(out_rx.try_recv().expect("sent").num_rows(), 2);
    let errors = err_rx.try_recv().expect("rejected");
    let code = errors.column_by_name(ERROR_CODE).expect("code");
    assert_eq!(
        arrow_cast::display::array_value_to_string(code, 0).expect("text"),
        "bad_value"
    );
    assert_eq!(
        texts(
            "SELECT concat_ws('|', i2, i4, i8, f4, f8, b, t, u, j, n, d, ts, \
             tz AT TIME ZONE 'UTC', encode(by, 'escape')) FROM es_bind ORDER BY i2 NULLS LAST"
        )
        .await,
        [
            "1|2|3|1.5|2.5|t|hi|67e55044-10b1-426f-9247-bb680e5fe0c8|{\"a\": [1]}|12.345|\
             2024-02-29|2024-02-29 10:11:12|2024-02-29 10:11:12|xy",
            ""
        ]
    );
}

/// Native field types bind as they are; batches with other fields get a
/// new plan; downstream that stops listening ends the node.
#[tokio::test]
async fn native_types_and_replans() {
    table("es_native", "id int8, ok bool", "").await;
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("ok", DataType::Boolean, true),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(vec![Some(7), None])),
            Arc::new(BooleanArray::from(vec![Some(true), Some(false)])),
        ],
    )
    .expect("batch");
    let v = script(
        "INSERT INTO es_native VALUES ($1, $2)",
        json!({ "each_record": true, "params": [{ "name": "id" }, { "name": "ok" }],
                "transaction": false }),
    );
    let out = run(v.clone(), vec![batch.clone()]).await.expect("run");
    assert!(Arc::ptr_eq(out[0].column(0), batch.column(0)));
    assert_eq!(
        texts("SELECT concat_ws(':', id, ok) FROM es_native ORDER BY id").await,
        ["7:t", "f"]
    );
    replans(
        ExecuteSqlScript::build(config(v.clone())).expect("build"),
        batch.clone(),
    )
    .await;
    let node = ExecuteSqlScript::build(config(v)).expect("build");
    let (tx, rx) = async_channel::bounded(2);
    tx.try_send(batch.clone()).expect("fits");
    tx.try_send(batch).expect("fits");
    drop(tx);
    let (nio, out) = io(Some(rx));
    drop(out);
    node.run(nio).await.expect("quiet");
}

/// A failing statement fails the node at `sql`, naming the record, and
/// with `transaction` nothing it ran stays; without, earlier statements
/// stay.
#[tokio::test]
async fn failures_roll_back() {
    table("es_tx", "n int4 PRIMARY KEY", "").await;
    let insert = |tx: bool| {
        script(
            "INSERT INTO es_tx VALUES ($1::int4)",
            json!({ "each_record": true, "params": [{ "name": "id" }], "transaction": tx }),
        )
    };
    let dup = notes(&[Some("1"), Some("1")], &[None, None]);
    let d = run(insert(true), vec![dup.clone()])
        .await
        .expect_err("duplicate");
    assert_eq!(d.summary, "Running the SQL for record 2 of a batch failed.");
    assert_eq!(d.location.path.expect("path").to_string(), "sql");
    assert_eq!(texts("SELECT count(*)::text FROM es_tx").await, ["0"]);
    run(insert(false), vec![dup]).await.expect_err("duplicate");
    assert_eq!(texts("SELECT count(*)::text FROM es_tx").await, ["1"]);
    let d = run(script("SELEC 1", json!({})), vec![])
        .await
        .expect_err("syntax");
    assert_eq!(
        (d.summary.as_str(), d.detail.is_some()),
        ("Running the SQL failed.", true)
    );
    let d = run(
        script(
            "INSERT INTO es_tx VALUES (1)",
            json!({ "each_record": true }),
        ),
        vec![notes(&[None], &[None])],
    )
    .await
    .expect_err("each");
    assert_eq!(d.summary, "Running the SQL for record 1 of a batch failed.");
}

/// Problems found once connected point at their key.
#[tokio::test]
async fn bad_statements() {
    let path = |d: &Diagnostic| {
        d.location
            .path
            .as_ref()
            .map(ToString::to_string)
            .unwrap_or_default()
    };
    let each =
        |sql: &str, params: Value| script(sql, json!({ "each_record": true, "params": params }));
    let batch = || notes(&[Some("1")], &[None]);
    let cases = [
        (
            each("SELECT $1::int4, $2::text", json!([{ "name": "id" }])),
            "params",
            "The SQL has 2 parameter(s) but \"params\" lists 1 field(s).",
        ),
        (
            each("SELECT $1::interval", json!([{ "name": "id" }])),
            "sql",
            "Parameter $1 has the type interval, which can't be bound.",
        ),
        (
            each("SELECT $1::int4", json!([{ "name": "nope" }])),
            "params[0].name",
            "The records have no field \"nope\". Did you mean \"note\"?",
        ),
        (
            each("SELECT 1; SELECT $1::int4", json!([{ "name": "id" }])),
            "sql",
            "Running the SQL failed.",
        ),
    ];
    for (v, at, want) in cases {
        let d = run(v, vec![batch()]).await.expect_err(want);
        assert_eq!((d.summary.as_str(), path(&d).as_str()), (want, at));
    }
}

/// Config problems are found at build; the password never shows in
/// `Debug`.
#[test]
fn checks_config() {
    let offline = |extra: Value| {
        let mut v = json!({ "host": "db", "database": "d", "user": "u", "password": "pw-7f3a",
            "sql": "SELECT 1" });
        if let Value::Object(m) = extra {
            for (k, x) in m {
                v[k] = x;
            }
        }
        v
    };
    let err = |extra: Value| {
        ExecuteSqlScript::build(config(offline(extra)))
            .err()
            .expect("error")
    };
    let path = |d: Diagnostic| d.location.path.map(|p| p.to_string()).unwrap_or_default();
    assert_eq!(path(err(json!({ "sql": " " }))), "sql");
    assert_eq!(path(err(json!({ "params": [{ "name": "a" }] }))), "params");
    assert_eq!(
        path(err(
            json!({ "each_record": true, "params": [{ "name": "" }] })
        )),
        "params[0].name"
    );
    assert_eq!(path(err(json!({ "user": "" }))), "user");
    let c: ExecuteSqlScriptConfig = config(offline(json!({})));
    assert!(c.transaction && !c.each_record);
    let text = format!("{c:?}");
    assert!(
        !text.contains("pw-7f3a") && text.contains("\"***\""),
        "{text}"
    );
}
