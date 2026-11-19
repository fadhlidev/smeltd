//! Tests of opening a connection outside a run and asking it its version
//! and columns, against SQLite files and a missing server.

use std::path::PathBuf;

use serde_json::json;
use smeltd_core::ValueType;

use crate::secrets::Secrets;
use crate::vars::RunContext;

/// A project folder with `connections/<name>.yaml` holding `text`.
fn project(name: &str, text: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("smeltd-probe-{}", uuid::Uuid::now_v7()));
    std::fs::create_dir_all(dir.join("connections")).expect("mkdir");
    std::fs::write(dir.join("connections").join(format!("{name}.yaml")), text).expect("write");
    dir
}

/// A context for `dir` whose secret `PW` is `pw-secret-7`.
fn context(dir: &PathBuf) -> RunContext {
    let secrets = Secrets::new(
        [("SMELTD_SECRET_PW".to_owned(), "pw-secret-7".to_owned())],
        None,
    );
    RunContext::new()
        .with_project_dir(dir)
        .with_secrets(secrets)
        .with_params([("DB".to_owned(), json!("shop.db"))])
}

/// A SQLite connection answers with its version and lists tables, views
/// and their columns in order, with the type each is read as.
#[tokio::test]
async fn sqlite_version_and_columns() {
    let dir = project("shop", "type: sqlite\ndatabase: ${DB}\n");
    let opened = context(&dir).open_connection("shop").expect("open");
    let db = &opened.database;
    let super::Pool::Sqlite(p) = &db.pool else {
        panic!("sqlite pool");
    };
    {
        sqlx::raw_sql(sqlx::AssertSqlSafe(
            "CREATE TABLE b (id INTEGER, at DATETIME, x BLOB); CREATE TABLE a (n TEXT); \
             CREATE VIEW v AS SELECT id FROM b;",
        ))
        .execute(p)
        .await
        .expect("setup");
    }
    let version = db.version().await.expect("version");
    assert!(version.starts_with('3'), "{version}");
    let cols = db.columns().await.expect("columns");
    let got: Vec<_> = cols
        .iter()
        .map(|c| {
            (
                c.schema.as_str(),
                c.table.as_str(),
                c.column.as_str(),
                c.type_name.as_str(),
                c.value_type,
            )
        })
        .collect();
    assert_eq!(
        got,
        [
            ("", "a", "n", "TEXT", Some(ValueType::String)),
            ("", "b", "id", "INTEGER", Some(ValueType::Integer)),
            ("", "b", "at", "DATETIME", Some(ValueType::Timestamp)),
            ("", "b", "x", "BLOB", Some(ValueType::Binary)),
            ("", "v", "id", "INTEGER", Some(ValueType::Integer)),
        ]
    );
    db.close().await;
    std::fs::remove_dir_all(&dir).expect("clean");
}

/// A server that isn't there fails with a message naming the connection,
/// with the secret password hidden.
#[tokio::test]
async fn unreachable_server_hides_secrets() {
    let dir = project(
        "pg",
        "type: postgres\nhost: 127.0.0.1\nport: 1\ndatabase: d\nuser: u\npassword: ${secret:PW}\n\
         pool:\n  acquire_timeout: 2\n",
    );
    let opened = context(&dir).open_connection("pg").expect("open");
    let d = opened.database.version().await.expect_err("no server");
    let d = opened.hide(d);
    assert!(
        d.summary.starts_with("Could not connect to the database"),
        "{}",
        d.summary
    );
    assert!(!format!("{d:?}{opened:?}").contains("pw-secret-7"));
    let e = opened.database.columns().await.expect_err("no server");
    assert!(e.summary.contains("127.0.0.1"), "{}", e.summary);
    std::fs::remove_dir_all(&dir).expect("clean");
}

/// Problems with the file come back as diagnostics, secrets masked.
#[test]
fn bad_files_are_reported() {
    let dir = project("bad", "type: mysql\nhost: h\nsslmode: ${secret:PW}\n");
    let ds = context(&dir).open_connection("bad").expect_err("bad");
    let text = format!("{ds:?}");
    assert!(!text.contains("pw-secret-7"), "{text}");
    assert!(text.contains("***") || !text.contains("pw-"), "{text}");
    let ds = context(&dir).open_connection("gone").expect_err("missing");
    assert!(ds.first_error().expect("error").summary.contains("gone"));
    let ds = RunContext::new()
        .open_connection("x")
        .expect_err("no project");
    assert!(ds.first_error().is_some());
    std::fs::remove_dir_all(&dir).expect("clean");
}

/// Each dialect asks a query of its own for the version and columns.
#[test]
fn every_dialect_has_queries() {
    use crate::dialect::Dialect;
    for d in [
        Dialect::Postgres,
        Dialect::Mysql,
        Dialect::Sqlite,
        Dialect::Sqlserver,
    ] {
        assert!(super::probe::version_sql(d).starts_with("SELECT"));
        assert!(super::probe::columns_sql(d).contains("ORDER BY"));
    }
}

/// Only a deadlock-victim error from the server makes a catalog read rerun.
#[test]
fn reruns_deadlock_victims_only() {
    use tiberius::error::Error;
    assert!(!super::probe::rerunnable(&Error::Protocol("boom".into())));
    assert!(!super::probe::rerunnable(&Error::Io {
        kind: std::io::ErrorKind::TimedOut,
        message: "late".into()
    }));
}
