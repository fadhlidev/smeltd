//! Tests of the database condition tasks: build checks, whole workflows
//! on SQLite files, and the database questions on every server (shared
//! reusable containers; tables are named `e2e_ce_*`).

use std::path::{Path, PathBuf};

use serde_json::{Value, json};
use smeltd_spec::Definition;
use tokio_util::sync::CancellationToken;

use super::*;
use crate::connections::Database;
use crate::nodes::postgres::testdb;
use crate::nodes::testservers::{LiteFile, Server, mariadb, mysql, setup, sqlserver};
use crate::secrets::Secrets;
use crate::{Registry, RunContext, RunReport, RunStatus, run_with};

/// Summary and config path of the build problem of task `T` for `config`.
fn error<T: TaskSpec>(config: Value) -> (String, String) {
    let c = serde_json::from_value(config).expect("config shape");
    match T::build(c) {
        Ok(_) => panic!("expected an error"),
        Err(d) => (d.summary, d.location.path.expect("path").to_string()),
    }
}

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

/// A project folder `tag` with `connections/<name>.yaml` for each
/// `(name, text)`.
fn project(tag: &str, files: &[(&str, String)]) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("smeltd-dbtask-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(dir.join("connections")).expect("mkdir");
    for (name, text) in files {
        let path = dir.join("connections").join(format!("{name}.yaml"));
        std::fs::write(path, text).expect("write");
    }
    dir
}

/// A run context for project `dir` whose secret `PW` is `pw-hidden-42`.
fn context(dir: &Path) -> RunContext {
    let secrets = Secrets::new(
        [("SMELTD_SECRET_PW".to_owned(), "pw-hidden-42".to_owned())],
        None,
    );
    RunContext::new()
        .with_process_env(std::iter::empty::<(String, String)>())
        .with_project_dir(dir)
        .with_secrets(secrets)
}

/// Runs a workflow of a start task and `task` (a YAML flow mapping with
/// id `t`) in `dir`.
async fn run(dir: &Path, task: &str) -> RunReport {
    let def = Definition::parse(&format!(
        "apiVersion: smeltd/v1\nkind: Workflow\nname: w\n\
         tasks: [{{ id: s, type: start }}, {task}]\nedges: [{{ from: s, to: t }}]\n"
    ))
    .expect("workflow parses");
    run_with(
        &Registry::builtin(),
        &def,
        &context(dir),
        &CancellationToken::new(),
    )
    .await
    .expect("run")
}

/// The problem of task `t` (the second) in `r`.
fn problem(r: &RunReport) -> String {
    let d = r.steps[1].error.as_ref().expect("problem");
    format!("{} {}", d.summary, d.detail.clone().unwrap_or_default())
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
