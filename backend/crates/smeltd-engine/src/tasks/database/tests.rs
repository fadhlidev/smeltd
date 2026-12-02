//! Tests of the database condition tasks: build checks, whole workflows
//! on SQLite files, and the database questions on every server (shared
//! reusable containers; tables are named `e2e_ce_*`).

use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

use super::*;
use crate::connections::Database;
use crate::nodes::postgres::testdb;
use crate::nodes::testservers::{
    LiteFile, Server, bigquery, clickhouse, mariadb, mysql, setup, snowflake, sqlserver,
};
use crate::tasks::testing::{error, problem, project, run};
use crate::{Registry, RunContext, RunReport, RunStatus};

/// Blank names, `table` with `sql`, nothing to count, `schema` with `sql`,
/// conditions on other fields and bad connection names are build errors.
#[test]
fn build_errors() {
    let (msg, at) = error::<TableExists>(json!({"connection": "c", "table": " "}));
    assert_eq!(
        (msg.as_str(), at.as_str()),
        ("\"table\" can't be empty.", "table")
    );
    let (msg, at) =
        error::<EvaluateRecordsNumber>(json!({"connection": "c", "table": "t", "sql": "s"}));
    assert!(msg.contains("not both"), "{msg}");
    assert_eq!(at, "sql");
    let (msg, at) = error::<EvaluateRecordsNumber>(json!({"connection": "c"}));
    assert!(msg.contains("Say what to count"), "{msg}");
    assert_eq!(at, "table");
    let (msg, at) =
        error::<EvaluateRecordsNumber>(json!({"connection": "c", "sql": "s", "schema": "x"}));
    assert!(msg.contains("goes with"), "{msg}");
    assert_eq!(at, "schema");
    let (_, at) = error::<EvaluateRecordsNumber>(json!({"connection": "c", "sql": ""}));
    assert_eq!(at, "sql");
    let (_, at) = error::<EvaluateRecordsNumber>(json!({"connection": "c", "table": "t",
        "condition": {"field": "n", "op": "gt", "value": 1}}));
    assert_eq!(at, "condition.field");
    let (_, at) = error::<EvaluateRecordsNumber>(json!({"connection": "c", "table": "t",
        "condition": {"field": "rows"}}));
    assert_eq!(at, "condition.op");
    let (msg, at) = error::<CheckConnections>(json!({"connections": []}));
    assert!(msg.contains("List the connections"), "{msg}");
    assert_eq!(at, "connections");
    let (msg, at) = error::<CheckConnections>(json!({"connections": ["ok", "a b"]}));
    assert!(msg.contains("can't name a connection"), "{msg}");
    assert_eq!(at, "connections[1]");
    let bad = json!({"connection": {"name": "c", "type": "mysql", "database": "d"}, "table": "t"});
    let (_, at) = error::<TableExists>(bad);
    assert!(at.starts_with("connection."), "{at}");
}

/// The record the row-count condition sees holds one `rows` value.
#[test]
fn row_count_record() {
    let r = rows_record(7);
    assert_eq!(r.num_rows(), 1);
    assert_eq!(r.schema().field(0).name(), ROWS);
}

/// On a SQLite file: tables are found or not, rows of a table or query are
/// counted against a condition (default: some rows), and every listed
/// connection must answer, without showing secrets.
#[tokio::test]
async fn tasks_on_sqlite() {
    let lite = LiteFile::new(
        "dbtask",
        "shop",
        "CREATE TABLE orders (n INTEGER); \
        INSERT INTO orders VALUES (1), (2), (3); CREATE TABLE empty (n INTEGER)",
    )
    .await;
    let file = lite.server.connection["database"]
        .as_str()
        .expect("path")
        .to_owned();
    let dir = project(
        "lite",
        &[
            ("shop", format!("type: sqlite\ndatabase: '{file}'\n")),
            (
                "down",
                "type: postgres\nhost: 127.0.0.1\nport: 1\ndatabase: d\nuser: u\n\
                  password: ${secret:PW}\npool:\n  acquire_timeout: 2\n"
                    .to_owned(),
            ),
        ],
    );
    let ok = |r: &RunReport| r.status == RunStatus::Succeeded;
    let t = |rest: &str| format!("{{ id: t, type: {rest} }}");
    assert!(ok(&run(
        &dir,
        &t("table_exists, connection: shop, table: orders")
    )
    .await));
    let r = run(
        &dir,
        &t("table_exists, connection: shop, schema: main, table: nope"),
    )
    .await;
    assert_eq!(problem(&r).trim(), "The table \"main.nope\" isn't there.");
    let count = "evaluate_records_number_in_a_table, connection: shop";
    assert!(ok(&run(&dir, &t(&format!("{count}, table: orders"))).await));
    let r = run(&dir, &t(&format!("{count}, table: empty"))).await;
    assert!(problem(&r).contains("row count (0)"), "{}", problem(&r));
    let cond = "condition: { field: rows, op: eq, value: 2 }";
    let sql = format!("{count}, sql: 'SELECT n FROM orders WHERE n > 1;', {cond}");
    assert!(ok(&run(&dir, &t(&sql)).await));
    let r = run(&dir, &t(&format!("{count}, table: gone"))).await;
    assert!(problem(&r).contains("refused the query"), "{}", problem(&r));
    assert!(ok(
        &run(&dir, &t("check_connections, connections: [shop]")).await
    ));
    let r = run(&dir, &t("check_connections, connections: [shop, down]")).await;
    let why = problem(&r);
    assert!(why.contains("Could not connect"), "{why}");
    assert!(!format!("{r:?}").contains("pw-hidden-42"));
    let r = run(&dir, &t("check_connections, connections: [down, gone]")).await;
    let why = problem(&r);
    assert!(why.starts_with("2 connections don't answer. "), "{why}");
    assert!(!why.contains("pw-hidden-42"), "{why}");
    let r = run(&dir, &t("check_connections, connections: [gone]")).await;
    assert!(problem(&r).contains("gone"), "{}", problem(&r));
    std::fs::remove_dir_all(&dir).expect("clean");
}

/// Outside a project a named connection wasn't read: the task says so.
#[tokio::test]
async fn named_connection_outside_a_run() {
    let task = TableExists::build(
        serde_json::from_value(json!({"connection": "c", "table": "t"})).expect("shape"),
    )
    .expect("build");
    let run = RunContext::new();
    let cx = TaskContext {
        previous: std::sync::Arc::default(),
        record: None,
        registry: std::sync::Arc::new(Registry::builtin()),
        vars: std::sync::Arc::new(crate::vars::RunVars::new(
            run.clone(),
            Default::default(),
            "w".into(),
        )),
        run: std::sync::Arc::new(run),
        cancel: CancellationToken::new(),
        children: std::sync::Arc::default(),
    };
    let d = task.run(cx).await.expect_err("not read");
    assert!(d.summary.contains("wasn't read"), "{}", d.summary);
}

/// Asks `server` whether `e2e_ce_rows` (3 rows) and a missing table are
/// there, in the current schema and in `schema`, and counts rows.
async fn questions(connection: &Value, schema: &str) {
    let conn = serde_json::from_value(connection.clone()).expect("connection");
    let db = Database::open(&conn).expect("open");
    assert!(db.table_exists(None, "e2e_ce_rows").await.expect("exists"));
    assert!(
        db.table_exists(Some(schema), "e2e_ce_rows")
            .await
            .expect("in schema")
    );
    assert!(!db.table_exists(None, "e2e_ce_nope").await.expect("missing"));
    assert!(
        !db.table_exists(Some("e2e_ce_x"), "e2e_ce_rows")
            .await
            .expect("other schema")
    );
    assert_eq!(db.count_table(None, "e2e_ce_rows").await.expect("count"), 3);
    assert_eq!(
        db.count_table(Some(schema), "e2e_ce_rows")
            .await
            .expect("count"),
        3
    );
    let n = db
        .count_rows("SELECT n FROM e2e_ce_rows WHERE n > 1 ;")
        .await
        .expect("count");
    assert_eq!(n, 2);
    let d = db
        .count_table(None, "e2e_ce_nope")
        .await
        .expect_err("missing");
    assert!(
        d.summary.starts_with("The database refused the query"),
        "{}",
        d.summary
    );
    db.close().await;
}

/// The SQL setting up `e2e_ce_rows` with three rows.
const SETUP: &str = "DROP TABLE IF EXISTS e2e_ce_rows; CREATE TABLE e2e_ce_rows (n INT); \
    INSERT INTO e2e_ce_rows VALUES (1), (2), (3)";

/// Every question works on PostgreSQL.
#[tokio::test]
async fn questions_on_postgres() {
    testdb::table(
        "e2e_ce_rows",
        "n INT",
        "INSERT INTO e2e_ce_rows VALUES (1), (2), (3)",
    )
    .await;
    let mut c = testdb::login();
    c["name"] = json!("pg");
    c["type"] = json!("postgres");
    questions(&c, "public").await;
}

/// Every question works on MySQL, MariaDB and SQL Server.
#[tokio::test]
async fn questions_on_servers() {
    let all: [(&Server, &str); 3] = [(mysql(), "test"), (mariadb(), "test"), (sqlserver(), "dbo")];
    for (server, schema) in all {
        setup(server, SETUP).await;
        questions(&server.connection, schema).await;
    }
}

/// Every question works on ClickHouse, where a schema is a database.
#[tokio::test]
async fn questions_on_clickhouse() {
    setup(
        clickhouse(),
        "DROP TABLE IF EXISTS e2e_ce_rows; CREATE TABLE e2e_ce_rows (n Int32) ENGINE = Memory; \
         INSERT INTO e2e_ce_rows VALUES (1), (2), (3)",
    )
    .await;
    questions(&clickhouse().connection, "test").await;
}

/// Every question works on Snowflake.
#[tokio::test]
async fn questions_on_snowflake() {
    setup(
        snowflake(),
        r#"DROP TABLE IF EXISTS "e2e_ce_rows"; CREATE TABLE "e2e_ce_rows" ("n" INT);
         INSERT INTO "e2e_ce_rows" VALUES (1), (2), (3)"#,
    )
    .await;
    questions(&snowflake().connection, "PUBLIC").await;
}

/// Every question works on BigQuery, where a schema is a dataset.
#[tokio::test]
async fn questions_on_bigquery() {
    let _turn = crate::nodes::testservers::bigquery_turn().await;
    setup(
        bigquery(),
        "DROP TABLE IF EXISTS e2e_ce_rows; CREATE TABLE e2e_ce_rows (n INT64);
         INSERT INTO e2e_ce_rows VALUES (1), (2), (3)",
    )
    .await;
    questions(&bigquery().connection, "test").await;
}
