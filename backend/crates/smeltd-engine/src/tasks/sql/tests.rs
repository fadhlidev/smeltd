//! Tests of the `sql` task: build checks, whole workflows on SQLite files
//! (transactions, script files, secrets), and scripts on every server
//! (shared reusable containers; tables are named `e2e_sq_*`).

use serde_json::{Value, json};

use super::*;
use crate::RunStatus;
use crate::connections::Database;
use crate::nodes::postgres::testdb;
use crate::nodes::testservers::{
    self, LiteFile, bigquery, clickhouse, mariadb, mysql, snowflake, sqlserver,
};
use crate::tasks::testing::{error, problem, project, run};

/// Both or neither of `sql` and `file`, blank text, a bad file pattern
/// and a connection with wrong keys are refused at their key.
#[test]
fn build_errors() {
    let (msg, at) = error::<Sql>(json!({"connection": "c", "sql": "s", "file": "f"}));
    assert!(msg.contains("not both"), "{msg}");
    assert_eq!(at, "file");
    let (msg, at) = error::<Sql>(json!({"connection": "c"}));
    assert!(msg.contains("Give the SQL"), "{msg}");
    assert_eq!(at, "sql");
    let (msg, at) = error::<Sql>(json!({"connection": "c", "sql": "  "}));
    assert_eq!(
        (msg.as_str(), at.as_str()),
        ("\"sql\" can't be empty.", "sql")
    );
    let (_, at) = error::<Sql>(json!({"connection": "c", "file": ""}));
    assert_eq!(at, "file");
    let (_, at) = error::<Sql>(json!({"connection": "c", "file": "a/[x.sql"}));
    assert_eq!(at, "file");
    let bad = json!({"connection": {"name": "c", "type": "mysql", "database": "d"}, "sql": "s"});
    let (_, at) = error::<Sql>(bad);
    assert!(at.starts_with("connection."), "{at}");
    let ok: SqlConfig = serde_json::from_value(json!({"connection": "c", "sql": "s"})).expect("ok");
    assert!(ok.transaction);
    assert!(Sql::build(ok).is_ok());
}

/// On a SQLite file: a script runs and counts the rows it changed, a
/// failing statement undoes the whole script in a transaction but keeps
/// the earlier ones without, scripts come from files, and a connection
/// that doesn't answer fails the task without showing its secret.
#[tokio::test]
async fn sql_on_sqlite() {
    let lite = LiteFile::new("sqltask", "shop", "CREATE TABLE t (n INTEGER)").await;
    let file = lite.server.connection["database"]
        .as_str()
        .expect("path")
        .to_owned();
    let dir = project(
        "sql",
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
    let t = |rest: &str| format!("{{ id: t, type: sql, {rest} }}");
    let r = run(
        &dir,
        &t("connection: shop, sql: 'INSERT INTO t VALUES (1), (2)'"),
    )
    .await;
    assert_eq!(r.status, RunStatus::Succeeded, "{:?}", r.steps[1].error);
    assert_eq!(r.steps[1].records_out, 2);
    let bad = "sql: 'INSERT INTO t VALUES (3); INSERT INTO gone VALUES (4)'";
    let r = run(&dir, &t(&format!("connection: shop, {bad}"))).await;
    assert!(problem(&r).contains("refused the SQL"), "{}", problem(&r));
    assert_eq!(rows(&lite.server.connection).await, 2, "rolled back");
    let r = run(
        &dir,
        &t(&format!("connection: shop, transaction: false, {bad}")),
    )
    .await;
    assert_eq!(r.status, RunStatus::Failed);
    assert_eq!(rows(&lite.server.connection).await, 3, "first kept");
    std::fs::create_dir_all(dir.join("sql")).expect("mkdir");
    std::fs::write(dir.join("sql/clean.sql"), "DELETE FROM t WHERE n > 1;\n").expect("write");
    let r = run(&dir, &t("connection: shop, file: sql/clean.sql")).await;
    assert_eq!(r.steps[1].records_out, 2, "{:?}", r.steps[1].error);
    assert_eq!(rows(&lite.server.connection).await, 1);
    let r = run(&dir, &t("connection: shop, file: sql/gone.sql")).await;
    assert!(problem(&r).contains("gone.sql"), "{}", problem(&r));
    std::fs::write(dir.join("sql/bin.sql"), [0xff, 0xfe]).expect("write");
    let r = run(&dir, &t("connection: shop, file: sql/bin.sql")).await;
    assert!(problem(&r).contains("isn't UTF-8"), "{}", problem(&r));
    let r = run(&dir, &t("connection: down, sql: 'SELECT 1'")).await;
    assert!(problem(&r).contains("Could not connect"), "{}", problem(&r));
    assert!(!format!("{r:?}").contains("pw-hidden-42"));
    std::fs::remove_dir_all(&dir).expect("clean");
}

/// Rows of `e2e_sq_t` (or `t` on SQLite) on the database of `connection`.
async fn rows(connection: &Value) -> i64 {
    let conn = serde_json::from_value(connection.clone()).expect("connection");
    let db = Database::open(&conn).expect("open");
    let table = if connection["type"] == "sqlite" {
        "t"
    } else {
        "e2e_sq_t"
    };
    let n = db.count_table(None, table).await.expect("count");
    db.close().await;
    n
}

/// Runs scripts on `connection`: a committed one counts its rows, a
/// failing one in a transaction changes nothing, one without keeps the
/// statements before the failure.
async fn scripts(connection: &Value) {
    let conn = serde_json::from_value(connection.clone()).expect("connection");
    let db = Database::open(&conn).expect("open");
    let n = db
        .run_script(
            "INSERT INTO e2e_sq_t VALUES (1); INSERT INTO e2e_sq_t VALUES (2), (3)",
            true,
        )
        .await
        .expect("script");
    assert_eq!(n, 3);
    let bad = "INSERT INTO e2e_sq_t VALUES (4); INSERT INTO e2e_sq_gone VALUES (5)";
    let d = db.run_script(bad, true).await.expect_err("refused");
    assert!(
        d.summary.starts_with("The database refused the SQL"),
        "{}",
        d.summary
    );
    assert_eq!(rows(connection).await, 3, "rolled back");
    db.run_script(bad, false).await.expect_err("refused");
    assert_eq!(rows(connection).await, 4, "first kept");
    db.close().await;
}

/// The SQL setting up an empty `e2e_sq_t`.
const SETUP: &str = "DROP TABLE IF EXISTS e2e_sq_t; CREATE TABLE e2e_sq_t (n INT)";

/// Scripts run on PostgreSQL.
#[tokio::test]
async fn scripts_on_postgres() {
    testdb::table("e2e_sq_t", "n INT", "").await;
    let mut c = testdb::login();
    c["name"] = json!("pg");
    c["type"] = json!("postgres");
    scripts(&c).await;
}

/// Scripts run on MySQL, MariaDB and SQL Server.
#[tokio::test]
async fn scripts_on_servers() {
    for server in [mysql(), mariadb(), sqlserver()] {
        testservers::setup(server, SETUP).await;
        scripts(&server.connection).await;
    }
}

/// ClickHouse runs every statement and has no transactions: statements
/// before a failure stay either way.
#[tokio::test]
async fn scripts_on_clickhouse() {
    let server = clickhouse();
    testservers::setup(
        server,
        "DROP TABLE IF EXISTS e2e_sq_t; CREATE TABLE e2e_sq_t (n Int32) ENGINE = Memory",
    )
    .await;
    let conn = serde_json::from_value(server.connection.clone()).expect("connection");
    let db = Database::open(&conn).expect("open");
    let n = db
        .run_script(
            "INSERT INTO e2e_sq_t VALUES (1); INSERT INTO e2e_sq_t VALUES (2), (3)",
            true,
        )
        .await
        .expect("script");
    assert_eq!(n, 3);
    let bad = "INSERT INTO e2e_sq_t VALUES (4); INSERT INTO e2e_sq_gone VALUES (5)";
    let d = db.run_script(bad, true).await.expect_err("refused");
    assert!(
        d.summary.starts_with("The database refused the SQL"),
        "{}",
        d.summary
    );
    assert_eq!(rows(&server.connection).await, 4, "no transaction");
    db.close().await;
}

/// Snowflake runs every statement, one request each, and has no
/// transactions: statements before a failure stay either way.
#[tokio::test]
async fn scripts_on_snowflake() {
    let server = snowflake();
    testservers::setup(
        server,
        r#"DROP TABLE IF EXISTS "e2e_sq_t"; CREATE TABLE "e2e_sq_t" ("n" INT)"#,
    )
    .await;
    let conn = serde_json::from_value(server.connection.clone()).expect("connection");
    let db = Database::open(&conn).expect("open");
    let n = db
        .run_script(
            r#"INSERT INTO "e2e_sq_t" VALUES (1); INSERT INTO "e2e_sq_t" VALUES (2), (3);"#,
            true,
        )
        .await
        .expect("script");
    assert_eq!(n, 3);
    let bad = r#"INSERT INTO "e2e_sq_t" VALUES (4); INSERT INTO e2e_sq_gone VALUES (5)"#;
    let d = db.run_script(bad, true).await.expect_err("refused");
    assert!(
        d.summary.starts_with("The database refused the SQL"),
        "{}",
        d.summary
    );
    assert_eq!(rows(&server.connection).await, 4, "no transaction");
    db.close().await;
}

/// BigQuery runs every statement, one request each, and has no
/// transactions: statements before a failure stay either way.
#[tokio::test]
async fn scripts_on_bigquery() {
    let _turn = crate::nodes::testservers::bigquery_turn().await;
    let server = bigquery();
    testservers::setup(
        server,
        "DROP TABLE IF EXISTS e2e_sq_t; CREATE TABLE e2e_sq_t (n INT64)",
    )
    .await;
    let conn = serde_json::from_value(server.connection.clone()).expect("connection");
    let db = Database::open(&conn).expect("open");
    db.run_script(
        "INSERT INTO e2e_sq_t VALUES (1); INSERT INTO e2e_sq_t VALUES (2), (3);",
        true,
    )
    .await
    .expect("script");
    let bad = "INSERT INTO e2e_sq_t VALUES (4); INSERT INTO e2e_sq_gone VALUES (5)";
    let d = db.run_script(bad, true).await.expect_err("refused");
    assert!(
        d.summary.starts_with("The database refused the SQL"),
        "{}",
        d.summary
    );
    assert_eq!(rows(&server.connection).await, 4, "no transaction");
    db.close().await;
}
