//! Tests of `execute_sql_script` running the SQL of a whole batch in one
//! call on a real PostgreSQL server.

use std::sync::Arc;

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use serde_json::{Value, json};

use super::*;
use crate::nodes::postgres::testdb::{login, table, texts};
use crate::nodes::testing::{collect, config};

/// Config running `sql` per record with `params`, plus `extra`.
fn each(sql: &str, params: &[&str], extra: Value) -> Value {
    let mut v = login();
    v["sql"] = json!(sql);
    v["each_record"] = json!(true);
    if !params.is_empty() {
        let p: Vec<Value> = params.iter().map(|n| json!({ "name": n })).collect();
        v["params"] = json!(p);
    }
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

/// `n` records with integer `id` 1..=n and text `note` `n<id>` (null for
/// every third).
fn records(n: i64) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("note", DataType::Utf8, true),
    ]));
    let notes: Vec<Option<String>> = (1..=n)
        .map(|i| (i % 3 != 0).then(|| format!("n{i}")))
        .collect();
    let columns: Vec<ArrayRef> = vec![
        Arc::new(Int64Array::from_iter_values(1..=n)),
        Arc::new(StringArray::from(notes)),
    ];
    RecordBatch::try_new(schema, columns).expect("batch")
}

/// A batch runs in one call of the function, in record order, each run
/// seeing the ones before it; nulls and empty batches bind.
#[tokio::test]
async fn runs_a_batch_in_one_call() {
    table("eb_call", "id int8, note text, seen int8, query text", "").await;
    let sql = "INSERT INTO eb_call SELECT $1, $2, count(*), current_query() FROM eb_call";
    let input = vec![records(500), records(0), records(2)];
    let out = run(each(sql, &["id", "note"], json!({})), input)
        .await
        .expect("run");
    assert_eq!(out.iter().map(RecordBatch::num_rows).sum::<usize>(), 502);
    assert_eq!(
        texts(
            "SELECT count(*) FILTER (WHERE seen = n - 1)::text \
             || '|' || count(*) FILTER (WHERE note IS NULL)::text \
             || '|' || count(*) FILTER (WHERE query LIKE '%smeltd_each_record%')::text \
             FROM (SELECT *, row_number() OVER () AS n FROM eb_call) t"
        )
        .await,
        ["502|166|502"]
    );
}

/// Without params the SQL runs once per record through the function too.
#[tokio::test]
async fn runs_without_params() {
    table("eb_plain", "query text", "").await;
    run(
        each(
            "insert into eb_plain values (current_query())",
            &[],
            json!({}),
        ),
        vec![records(3), records(0)],
    )
    .await
    .expect("run");
    assert_eq!(
        texts(
            "SELECT count(*) FILTER (WHERE query LIKE '%smeltd_each_record%')::text FROM eb_plain"
        )
        .await,
        ["3"]
    );
}

/// A failing record makes the batch run per record: what ran before it
/// stays without a transaction, nothing stays with one, and the error
/// names the record.
#[tokio::test]
async fn failures_run_per_record() {
    table("eb_fail", "id int8 PRIMARY KEY", "").await;
    let sql = "INSERT INTO eb_fail VALUES ($1)";
    let dup = records(3);
    let both = arrow_select::concat::concat_batches(&dup.schema(), &[dup.clone(), dup.slice(1, 1)])
        .expect("concat");
    let d = run(each(sql, &["id"], json!({})), vec![both.clone()])
        .await
        .expect_err("duplicate");
    assert_eq!(d.summary, "Running the SQL for record 4 of a batch failed.");
    assert_eq!(texts("SELECT count(*)::text FROM eb_fail").await, ["0"]);
    let d = run(
        each(sql, &["id"], json!({ "transaction": false })),
        vec![both],
    )
    .await
    .expect_err("duplicate");
    assert_eq!(d.summary, "Running the SQL for record 4 of a batch failed.");
    assert_eq!(texts("SELECT count(*)::text FROM eb_fail").await, ["3"]);
}

/// SQL a function can't run the same way runs per record as before.
#[tokio::test]
async fn keeps_per_record_sql() {
    table("eb_keep", "id int8, query text", "").await;
    let sql = "INSERT INTO eb_keep VALUES ($1, current_query()) RETURNING id";
    run(each(sql, &["id"], json!({})), vec![records(2)])
        .await
        .expect("run");
    assert_eq!(
        texts(
            "SELECT count(*) FILTER (WHERE query LIKE '%smeltd_each_record%')::text FROM eb_keep"
        )
        .await,
        ["0"]
    );
    let d = run(each("SELECT nope()", &[], json!({})), vec![records(2)])
        .await
        .expect_err("no function");
    assert_eq!(d.summary, "Running the SQL for record 1 of a batch failed.");
    // A function the server refuses to create leaves the SQL per record,
    // where the server says what is wrong with it.
    let d = run(each("UPDATE eb_keep SET", &[], json!({})), vec![records(1)])
        .await
        .expect_err("syntax");
    assert_eq!(d.summary, "Running the SQL for record 1 of a batch failed.");
}
