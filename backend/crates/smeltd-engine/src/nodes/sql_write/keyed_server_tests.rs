//! Tests of `upsert`, `update` and `delete` through a `connection` to real
//! MySQL, MariaDB, SQL Server, ClickHouse, Snowflake (fakesnow), BigQuery
//! (the BigQuery emulator) and PostgreSQL servers (the shared reusable
//! containers). Tables are named `e2e_kc_*`, unused by any other test, and
//! dropped before they are made.

use serde_json::{Value, json};

use super::keyed_tests::{by_id, people, rows, run};
use crate::nodes::postgres::testdb;
use crate::nodes::testservers::{
    Server, bigquery, bigquery_tables, clickhouse, mariadb, mysql, setup, snowflake, sqlserver,
};

/// Upserts (last record of a key winning), updates, deletes, and a
/// `missing: fail` undoing everything, on `table` of `server`; `make`
/// (re)creates the table holding ids 1 (`a`) and 2 (`b`).
async fn every_action(server: &Server, table: &str, make: &str) {
    setup(server, make).await;
    let up = vec![
        people(&[2, 3, 3], &[Some("x"), Some("first"), Some("y")]),
        people(&[2], &[Some("z")]),
    ];
    run("upsert", by_id(server, table, json!({})), up)
        .await
        .expect("upsert");
    assert_eq!(rows(server, table).await, ["1:a", "2:z", "3:y"]);
    // A second run on a pooled connection finds no leftover stage.
    run(
        "update",
        by_id(server, table, json!({})),
        vec![people(&[1, 9], &[Some("u"), None])],
    )
    .await
    .expect("update");
    assert_eq!(rows(server, table).await, ["1:u", "2:z", "3:y"]);
    let d = run(
        "delete",
        by_id(server, table, json!({ "missing": "fail" })),
        vec![people(&[1, 9], &[None, None])],
    )
    .await
    .expect_err("missing");
    assert!(
        d.summary.starts_with("1 key matches no row"),
        "{}",
        d.summary
    );
    assert_eq!(rows(server, table).await, ["1:u", "2:z", "3:y"]);
    run(
        "delete",
        by_id(server, table, json!({})),
        vec![people(&[1, 3], &[None, None])],
    )
    .await
    .expect("delete");
    assert_eq!(rows(server, table).await, ["2:z"]);
}

/// The table every MySQL-family test changes.
fn mysql_table(table: &str) -> String {
    format!(
        "DROP TABLE IF EXISTS {table};
         CREATE TABLE {table} (id BIGINT PRIMARY KEY, name VARCHAR(10), note VARCHAR(5) DEFAULT 'kept');
         INSERT INTO {table} (id, name) VALUES (1, 'a'), (2, 'b')"
    )
}

/// Every action on MySQL.
#[tokio::test]
async fn keyed_on_mysql() {
    every_action(mysql(), "e2e_kc_my", &mysql_table("e2e_kc_my")).await;
}

/// Every action on MariaDB.
#[tokio::test]
async fn keyed_on_mariadb() {
    every_action(mariadb(), "e2e_kc_maria", &mysql_table("e2e_kc_maria")).await;
}

/// Every action on SQL Server.
#[tokio::test]
async fn keyed_on_sqlserver() {
    every_action(
        sqlserver(),
        "e2e_kc_ms",
        "DROP TABLE IF EXISTS e2e_kc_ms;
         CREATE TABLE e2e_kc_ms (id BIGINT PRIMARY KEY, name NVARCHAR(10), note NVARCHAR(5) DEFAULT 'kept');
         INSERT INTO e2e_kc_ms (id, name) VALUES (1, 'a'), (2, 'b')",
    )
    .await;
}

/// A PostgreSQL `connection` runs the same `MERGE` as the login keys.
#[tokio::test]
async fn keyed_on_postgres_connection() {
    testdb::table(
        "e2e_kc_pg",
        "id int8 PRIMARY KEY, name text",
        "INSERT INTO e2e_kc_pg VALUES (1, 'a'), (2, 'b')",
    )
    .await;
    let login = testdb::login();
    let mut conn = json!({ "name": "pg", "type": "postgres" });
    if let Value::Object(m) = login {
        for (k, x) in m {
            conn[k] = x;
        }
    }
    let server = Server { connection: conn };
    run(
        "upsert",
        by_id(&server, "e2e_kc_pg", json!({})),
        vec![people(&[2, 3], &[Some("x"), Some("c")])],
    )
    .await
    .expect("upsert");
    assert_eq!(
        testdb::texts("SELECT id || ':' || name FROM e2e_kc_pg ORDER BY id").await,
        ["1:a", "2:x", "3:c"]
    );
}

/// Every action on ClickHouse, through mutations; no stage table is left
/// behind.
#[tokio::test]
async fn keyed_on_clickhouse() {
    let server = clickhouse();
    every_action(
        server,
        "e2e_kc_ch",
        "DROP TABLE IF EXISTS e2e_kc_ch;
         CREATE TABLE e2e_kc_ch (id Int64, name Nullable(String), note String DEFAULT 'kept')
             ENGINE = MergeTree ORDER BY id;
         INSERT INTO e2e_kc_ch (id, name) VALUES (1, 'a'), (2, 'b')",
    )
    .await;
    let left = crate::nodes::testservers::texts(
        server,
        "SELECT toString(count()) FROM system.tables
         WHERE database = currentDatabase() AND name LIKE 'smeltd\\_%'",
    )
    .await;
    assert_eq!(left, ["0"]);
}

/// Every action on Snowflake, through stage tables; none is left behind.
#[tokio::test]
async fn keyed_on_snowflake() {
    let server = snowflake();
    every_action(
        server,
        "e2e_kc_sf",
        r#"DROP TABLE IF EXISTS "e2e_kc_sf";
         CREATE TABLE "e2e_kc_sf" ("id" NUMBER(38, 0) PRIMARY KEY, "name" VARCHAR(10),
             "note" VARCHAR(5) DEFAULT 'kept');
         INSERT INTO "e2e_kc_sf" ("id", "name") VALUES (1, 'a'), (2, 'b')"#,
    )
    .await;
    let left = crate::nodes::testservers::texts(
        server,
        "SELECT count(*)::text FROM information_schema.tables
         WHERE table_schema = current_schema() AND (table_name ILIKE 'smeltd\\_stage%' OR table_name ILIKE 'smeltd\\_last%')",
    )
    .await;
    assert_eq!(left, ["0"]);
}

/// Every action on BigQuery, through stage tables; none is left behind.
#[tokio::test]
async fn keyed_on_bigquery() {
    let _turn = crate::nodes::testservers::bigquery_turn().await;
    every_action(
        bigquery(),
        "e2e_kc_bq",
        "DROP TABLE IF EXISTS e2e_kc_bq;
         CREATE TABLE e2e_kc_bq (id INT64, name STRING(10), note STRING(5) DEFAULT 'kept');
         INSERT INTO e2e_kc_bq (id, name) VALUES (1, 'a'), (2, 'b')",
    )
    .await;
    let left = bigquery_tables(&["smeltd_stage", "smeltd_last"]).await;
    assert!(left.is_empty(), "{left:?}");
}
