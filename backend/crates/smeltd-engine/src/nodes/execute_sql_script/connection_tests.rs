//! Tests of `execute_sql_script` through a `connection` on databases other
//! than PostgreSQL: SQLite files here, and the same runs on MySQL, MariaDB,
//! SQL Server, ClickHouse, Snowflake (fakesnow) and BigQuery (the BigQuery
//! emulator).

use std::sync::Arc;

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use serde_json::{Value, json};
use smeltd_core::Diagnostic;

use super::ExecuteSqlScript;
use crate::nodes::postgres::testdb;
use crate::nodes::testing::{collect, config};
use crate::nodes::testservers::{
    LiteFile, Server, bigquery, clickhouse, mariadb, mysql, setup, snowflake, sqlserver, texts,
};
use crate::registry::NodeSpec;

/// Config running `sql` on `server`, plus `extra`.
fn script(server: &Server, sql: &str, extra: Value) -> Value {
    let mut v = json!({ "connection": server.connection, "sql": sql });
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

/// Records with integer `id` and text `note`.
fn notes(ids: &[Option<i64>], notes: &[Option<&str>]) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("note", DataType::Utf8, true),
    ]));
    let columns: Vec<ArrayRef> = vec![
        Arc::new(Int64Array::from(ids.to_vec())),
        Arc::new(StringArray::from(notes.to_vec())),
    ];
    RecordBatch::try_new(schema, columns).expect("batch")
}

/// Every run the node does on `table` of `server` (made by `make`, with
/// `n` an integer primary key and `note` text), with `p1`/`p2` the
/// dialect's first two parameter marks.
async fn every_run(server: &Server, table: &str, make: &str, p1: &str, p2: &str) {
    setup(server, make).await;
    let count = format!("SELECT CAST(COUNT(*) AS CHAR(10)) FROM {table}");
    let count = if p1.starts_with('@') {
        count.replace("CHAR(10)", "VARCHAR(10)")
    } else {
        count
    };

    // Once: every statement runs, records pass on untouched.
    let once = format!("INSERT INTO {table} (n) VALUES (1); INSERT INTO {table} (n) VALUES (2)");
    let input = notes(&[Some(7)], &[None]);
    let out = run(script(server, &once, json!({})), vec![input.clone()])
        .await
        .expect("once");
    assert!(Arc::ptr_eq(out[0].column(0), input.column(0)));
    assert_eq!(texts(server, &count).await, ["2"]);

    // Per record with params, null bound as NULL, bad values rejected.
    let insert = format!("INSERT INTO {table} (n, note) VALUES ({p1}, {p2})");
    let each = json!({ "each_record": true, "params": [{ "name": "id" }, { "name": "note" }] });
    let out = run(
        script(server, &insert, each.clone()),
        vec![notes(&[Some(10), Some(11)], &[Some("a"), None])],
    )
    .await
    .expect("each");
    assert_eq!(out[0].num_rows(), 2);
    assert_eq!(
        texts(
            server,
            &format!("SELECT COALESCE(note, 'NULL') FROM {table} WHERE n >= 10 ORDER BY n")
        )
        .await,
        ["a", "NULL"]
    );

    // A failing record undoes the whole run in a transaction, not without.
    let dup = vec![notes(&[Some(20), Some(20)], &[None, None])];
    let d = run(script(server, &insert, each.clone()), dup.clone())
        .await
        .expect_err("duplicate");
    assert_eq!(d.summary, "Running the SQL for record 2 of a batch failed.");
    assert_eq!(texts(server, &count).await, ["4"]);
    let mut plain = each.clone();
    plain["transaction"] = json!(false);
    run(script(server, &insert, plain), dup)
        .await
        .expect_err("duplicate");
    assert_eq!(texts(server, &count).await, ["5"]);

    // Per record without params.
    let bump = format!("UPDATE {table} SET note = 'x' WHERE n = 1");
    run(
        script(server, &bump, json!({ "each_record": true })),
        vec![notes(&[None, None], &[None, None])],
    )
    .await
    .expect("each plain");
    assert_eq!(
        texts(server, &format!("SELECT note FROM {table} WHERE n = 1")).await,
        ["x"]
    );
}

/// Every run on SQLite; a parameter count other than `params` fails at
/// `params`, a field the records lack at its name.
#[tokio::test]
async fn runs_on_sqlite() {
    let lite = LiteFile::new("script", "notes", "").await;
    every_run(
        &lite.server,
        "notes",
        "CREATE TABLE notes (n INTEGER PRIMARY KEY, note TEXT)",
        "?",
        "?",
    )
    .await;
    let path = |d: &Diagnostic| d.location.path.as_ref().map(ToString::to_string);
    let batch = || vec![notes(&[Some(1)], &[None])];
    let one = json!({ "each_record": true, "params": [{ "name": "id" }] });
    let d = run(script(&lite.server, "SELECT ?, ?", one.clone()), batch())
        .await
        .expect_err("count");
    assert_eq!(
        d.summary,
        "The SQL has 2 parameter(s) but \"params\" lists 1 field(s)."
    );
    assert_eq!(path(&d).as_deref(), Some("params"));
    let bad = json!({ "each_record": true, "params": [{ "name": "nope" }] });
    let d = run(script(&lite.server, "SELECT ?", bad), batch())
        .await
        .expect_err("field");
    assert_eq!(path(&d).as_deref(), Some("params[0].name"));
    let d = run(script(&lite.server, "SELEC 1", json!({})), vec![])
        .await
        .expect_err("syntax");
    assert_eq!(d.summary, "Running the SQL failed.");
}

/// Every run on MySQL.
#[tokio::test]
async fn runs_on_mysql() {
    every_run(
        mysql(),
        "e2e_es_notes",
        "DROP TABLE IF EXISTS e2e_es_notes; \
         CREATE TABLE e2e_es_notes (n INT PRIMARY KEY, note VARCHAR(20))",
        "?",
        "?",
    )
    .await;
}

/// Every run on MariaDB.
#[tokio::test]
async fn runs_on_mariadb() {
    every_run(
        mariadb(),
        "e2e_es_notes",
        "DROP TABLE IF EXISTS e2e_es_notes; \
         CREATE TABLE e2e_es_notes (n INT PRIMARY KEY, note VARCHAR(20))",
        "?",
        "?",
    )
    .await;
}

/// Every run on SQL Server.
#[tokio::test]
async fn runs_on_sqlserver() {
    every_run(
        sqlserver(),
        "e2e_es_notes",
        "DROP TABLE IF EXISTS e2e_es_notes; \
         CREATE TABLE e2e_es_notes (n INT PRIMARY KEY, note NVARCHAR(20))",
        "@P1",
        "@P2",
    )
    .await;
}

/// SQL Server counts the parameters before any record runs; a statement
/// it can't describe runs anyway.
#[tokio::test]
async fn counts_sqlserver_params() {
    let server = sqlserver();
    setup(
        server,
        "DROP TABLE IF EXISTS e2e_es_count; CREATE TABLE e2e_es_count (n INT)",
    )
    .await;
    let one = json!({ "each_record": true, "params": [{ "name": "id" }] });
    let batch = || vec![notes(&[Some(1)], &[None])];
    let sql = "UPDATE e2e_es_count SET n = @P1 WHERE n = @P2";
    let d = run(script(server, sql, one.clone()), batch())
        .await
        .expect_err("count");
    assert_eq!(
        d.summary,
        "The SQL has 2 parameter(s) but \"params\" lists 1 field(s)."
    );
    assert_eq!(
        texts(
            server,
            "SELECT CAST(COUNT(*) AS VARCHAR(10)) FROM e2e_es_count"
        )
        .await,
        ["0"]
    );
    let temp = "INSERT INTO #nowhere (n) VALUES (@P1)";
    let d = run(script(server, temp, one), batch())
        .await
        .expect_err("no temp table");
    assert_eq!(d.summary, "Running the SQL for record 1 of a batch failed.");
}

/// A PostgreSQL `connection` runs as the login keys do.
#[tokio::test]
async fn runs_on_postgres_connection() {
    testdb::table("e2e_es_pg", "n int4", "").await;
    let mut conn = json!({ "name": "pg", "type": "postgres" });
    if let Value::Object(m) = testdb::login() {
        for (k, x) in m {
            conn[k] = x;
        }
    }
    let server = Server { connection: conn };
    run(
        script(&server, "INSERT INTO e2e_es_pg VALUES (1)", json!({})),
        vec![],
    )
    .await
    .expect("run");
    assert_eq!(testdb::texts("SELECT n::text FROM e2e_es_pg").await, ["1"]);
}

/// Login keys and a connection together are refused at build.
#[test]
fn connection_or_login() {
    let lite = json!({ "name": "lite", "type": "sqlite", "database": "x.db" });
    let mut v = script(&Server { connection: lite }, "SELECT 1", json!({}));
    v["user"] = json!("u");
    let d = ExecuteSqlScript::build(config(v)).err().expect("both");
    assert_eq!(
        d.location.path.map(|p| p.to_string()).as_deref(),
        Some("user")
    );
}

/// ClickHouse runs scripts once and per record with typed parameters
/// `{p1:Type}`; with no transactions, rows before a failure stay. Too few
/// fields for the parameters fail at `params`.
#[tokio::test]
async fn runs_on_clickhouse() {
    let server = clickhouse();
    setup(
        server,
        "DROP TABLE IF EXISTS e2e_es_notes; CREATE TABLE e2e_es_notes \
         (n Int64, note Nullable(String)) ENGINE = MergeTree ORDER BY n",
    )
    .await;
    let count = "SELECT toString(count()) FROM e2e_es_notes";
    let once = "INSERT INTO e2e_es_notes (n) VALUES (1); INSERT INTO e2e_es_notes (n) VALUES (2);";
    run(
        script(server, once, json!({})),
        vec![notes(&[Some(7)], &[None])],
    )
    .await
    .expect("once");
    assert_eq!(texts(server, count).await, ["2"]);

    let insert = "INSERT INTO e2e_es_notes (n, note) VALUES ({p1:Int64}, {p2:Nullable(String)})";
    let each = json!({ "each_record": true, "params": [{ "name": "id" }, { "name": "note" }] });
    run(
        script(server, insert, each.clone()),
        vec![notes(&[Some(10), Some(11)], &[Some("it's"), None])],
    )
    .await
    .expect("each");
    assert_eq!(
        texts(
            server,
            "SELECT ifNull(note, 'NULL') FROM e2e_es_notes WHERE n >= 10 ORDER BY n"
        )
        .await,
        ["it's", "NULL"]
    );

    // A null for a parameter that can't be null fails that record.
    let d = run(
        script(server, insert, each),
        vec![notes(&[Some(20), None], &[None, None])],
    )
    .await
    .expect_err("null");
    assert_eq!(d.summary, "Running the SQL for record 2 of a batch failed.");
    assert_eq!(texts(server, count).await, ["5"]);

    let one = json!({ "each_record": true, "params": [{ "name": "id" }] });
    let d = run(
        script(server, insert, one),
        vec![notes(&[Some(1)], &[None])],
    )
    .await
    .expect_err("count");
    assert_eq!(
        d.summary,
        "The SQL has 2 parameter(s) but \"params\" lists 1 field(s)."
    );
    let d = run(script(server, "SELEC 1", json!({})), vec![])
        .await
        .expect_err("syntax");
    assert_eq!(d.summary, "Running the SQL failed.");
}

/// The highest `{pN:Type}` of a ClickHouse statement; other names can't
/// be counted.
#[test]
fn counts_clickhouse_params() {
    use super::sql::clickhouse_params as n;
    assert_eq!(n("SELECT 1"), Some(0));
    assert_eq!(n("SELECT {p2:Int8}, {p1:String}"), Some(2));
    assert_eq!(n("SELECT { p3 : Int8 }"), Some(3));
    assert_eq!(n("SELECT {name:String}"), None);
    assert_eq!(n("SELECT '{', map('a', 1)"), Some(0));
    assert_eq!(n("SELECT {"), Some(0));
}

/// Snowflake runs scripts once (statement by statement) and per record
/// with `?` parameters bound as text; with no transactions, rows before a
/// failure stay. Too few fields for the parameters fail at `params`.
#[tokio::test]
async fn runs_on_snowflake() {
    let server = snowflake();
    setup(
        server,
        r#"DROP TABLE IF EXISTS "e2e_es_notes"; CREATE TABLE "e2e_es_notes"
         ("n" NUMBER(38, 0) NOT NULL, "note" TEXT)"#,
    )
    .await;
    let count = r#"SELECT count(*)::text FROM "e2e_es_notes""#;
    let once = r#"INSERT INTO "e2e_es_notes" ("n") VALUES (1);
        INSERT INTO "e2e_es_notes" ("n") VALUES (2);"#;
    run(
        script(server, once, json!({})),
        vec![notes(&[Some(7)], &[None])],
    )
    .await
    .expect("once");
    assert_eq!(texts(server, count).await, ["2"]);

    let insert = r#"INSERT INTO "e2e_es_notes" ("n", "note") VALUES (?, ?)"#;
    let each = json!({ "each_record": true, "params": [{ "name": "id" }, { "name": "note" }] });
    run(
        script(server, insert, each.clone()),
        vec![notes(&[Some(10), Some(11)], &[Some("it's"), None])],
    )
    .await
    .expect("each");
    assert_eq!(
        texts(
            server,
            r#"SELECT coalesce("note", 'NULL') FROM "e2e_es_notes" WHERE "n" >= 10 ORDER BY "n""#
        )
        .await,
        ["it's", "NULL"]
    );

    let d = run(
        script(server, insert, each),
        vec![notes(&[Some(20), None], &[None, None])],
    )
    .await
    .expect_err("null");
    assert_eq!(d.summary, "Running the SQL for record 2 of a batch failed.");
    assert_eq!(texts(server, count).await, ["5"]);

    let one = json!({ "each_record": true, "params": [{ "name": "id" }] });
    let d = run(
        script(server, insert, one),
        vec![notes(&[Some(1)], &[None])],
    )
    .await
    .expect_err("count");
    assert_eq!(
        d.summary,
        "The SQL has 2 parameter(s) but \"params\" lists 1 field(s)."
    );
    let d = run(script(server, "SELEC 1", json!({})), vec![])
        .await
        .expect_err("syntax");
    assert_eq!(d.summary, "Running the SQL failed.");
}

/// The `?` of a Snowflake statement, outside strings and names.
#[test]
fn counts_snowflake_params() {
    use datafusion::sql::sqlparser::dialect::SnowflakeDialect;
    let n = |sql: &str| super::sql::question_params(&SnowflakeDialect {}, sql);
    assert_eq!(n("SELECT 1"), Some(0));
    assert_eq!(n("SELECT ?, '?', \"?\", ?"), Some(2));
    assert_eq!(n("SELECT 'open"), None);
}

/// BigQuery runs scripts once (statement by statement) and per record
/// with `?` parameters bound as text; with no transactions, rows before a
/// failure stay. Too few fields for the parameters fail at `params`.
#[tokio::test]
async fn runs_on_bigquery() {
    let _turn = crate::nodes::testservers::bigquery_turn().await;
    let server = bigquery();
    setup(
        server,
        "DROP TABLE IF EXISTS e2e_es_notes; CREATE TABLE e2e_es_notes (n INT64, note STRING)",
    )
    .await;
    let count = "SELECT CAST(COUNT(*) AS STRING) FROM e2e_es_notes";
    let once = "INSERT INTO e2e_es_notes (n) VALUES (1);
        INSERT INTO e2e_es_notes (n) VALUES (2);";
    run(
        script(server, once, json!({})),
        vec![notes(&[Some(7)], &[None])],
    )
    .await
    .expect("once");
    assert_eq!(texts(server, count).await, ["2"]);

    let insert = "INSERT INTO e2e_es_notes (n, note) VALUES (CAST(? AS INT64), ?)";
    let each = json!({ "each_record": true, "params": [{ "name": "id" }, { "name": "note" }] });
    run(
        script(server, insert, each),
        vec![notes(&[Some(10), Some(11)], &[Some("it's"), None])],
    )
    .await
    .expect("each");
    assert_eq!(
        texts(
            server,
            "SELECT COALESCE(note, 'NULL') FROM e2e_es_notes WHERE n >= 10 ORDER BY n"
        )
        .await,
        ["it's", "NULL"]
    );

    // A note that isn't a number fails its record; earlier ones stay.
    let twice = json!({ "each_record": true, "params": [{ "name": "note" }, { "name": "note" }] });
    let d = run(
        script(server, insert, twice),
        vec![notes(&[None, None], &[Some("20"), Some("x")])],
    )
    .await
    .expect_err("not a number");
    assert_eq!(d.summary, "Running the SQL for record 2 of a batch failed.");
    assert_eq!(texts(server, count).await, ["5"]);

    let one = json!({ "each_record": true, "params": [{ "name": "id" }] });
    let d = run(
        script(server, insert, one),
        vec![notes(&[Some(1)], &[None])],
    )
    .await
    .expect_err("count");
    assert_eq!(
        d.summary,
        "The SQL has 2 parameter(s) but \"params\" lists 1 field(s)."
    );
    let d = run(script(server, "SELEC 1", json!({})), vec![])
        .await
        .expect_err("syntax");
    assert_eq!(d.summary, "Running the SQL failed.");
}

/// The `?` of a BigQuery statement, outside strings and names.
#[test]
fn counts_bigquery_params() {
    use datafusion::sql::sqlparser::dialect::BigQueryDialect;
    let n = |sql: &str| super::sql::question_params(&BigQueryDialect {}, sql);
    assert_eq!(n("SELECT 1"), Some(0));
    assert_eq!(n("SELECT ?, '?', `?`, \"?\", ?"), Some(2));
    assert_eq!(n("SELECT 'open"), None);
}
