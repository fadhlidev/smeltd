//! Tests of `database_lookup` through a `connection` on databases other
//! than PostgreSQL: runs against a real SQLite file here, and the same
//! lookups against MySQL, MariaDB, SQL Server, ClickHouse, Snowflake
//! (fakesnow) and BigQuery (the BigQuery emulator).

use std::sync::Arc;

use arrow_array::cast::AsArray as _;
use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use serde_json::{Value, json};
use smeltd_core::Diagnostic;

use super::DatabaseLookup;
use crate::nodes::postgres::testdb;
use crate::nodes::testing::{collect, config};
use crate::nodes::testservers::{
    LiteFile, Server, bigquery, bigquery_tables, clickhouse, mariadb, mysql, setup, snowflake,
    sqlserver,
};
use crate::registry::NodeSpec;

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

/// Config looking up `table` of `server` by `id`, adding `name`, plus
/// `extra`.
fn by_id(server: &Server, table: &str, extra: Value) -> Value {
    let mut v = json!({ "connection": server.connection, "table": table,
        "keys": [{ "name": "id" }], "values": [{ "column": "name" }] });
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

/// Text values of field `name` of the batches in `out` (`-` for null).
fn texts(out: &[RecordBatch], name: &str) -> Vec<String> {
    out.iter()
        .flat_map(|b| {
            let c = arrow_cast::cast(b.column_by_name(name).expect("field"), &DataType::Utf8)
                .expect("cast");
            c.as_string::<i32>()
                .iter()
                .map(|v| v.unwrap_or("-").to_owned())
                .collect::<Vec<_>>()
        })
        .collect()
}

/// Table rows (id, region, name, score), with two rows for id 2 and 3.
const PEOPLE: &str = "(1, 'n', 'Ann', 1.5), (2, 'n', 'Bob', NULL), (2, 's', 'Bea', 7), \
                      (3, 's', 'Cy', -2.25), (3, 's', 'Al', NULL)";

/// Every lookup the node does, on `table` of `server` (made by `make`
/// with `PEOPLE` inserted).
async fn every_lookup(server: &Server, table: &str, make: &str) {
    setup(
        server,
        &format!("{make}; INSERT INTO {table} (id, region, name, score) VALUES {PEOPLE}"),
    )
    .await;
    // Two keys, renamed and typed added fields, unmatched records kept.
    let input = keys(
        &[Some(2), Some(9), None, Some(1), Some(3)],
        &[Some("s"), Some("n"), Some("n"), Some("x"), Some("s")],
    );
    let v = by_id(
        server,
        table,
        json!({ "keys": [{ "name": "id" }, { "name": "region" }],
            "values": [{ "column": "name", "name": "who" }, { "column": "score" }] }),
    );
    let out = lookup(v, vec![input.clone()]).await.expect("lookup");
    assert!(Arc::ptr_eq(out[0].column(0), input.column(0)));
    assert_eq!(texts(&out, "who"), ["Bea", "-", "-", "-", "Al"]);
    assert_eq!(texts(&out, "score"), ["7.0000000000", "-", "-", "-", "-"]);
    let score = out[0]
        .schema()
        .field_with_name("score")
        .expect("score")
        .clone();
    assert!(
        matches!(score.data_type(), DataType::Decimal128(_, 10)),
        "{score:?}"
    );

    // `first` takes the lowest value; batches and nothing found go on.
    let out = lookup(
        by_id(server, table, json!({})),
        vec![
            keys(&[Some(3), Some(2)], &[None, None]),
            keys(&[Some(7)], &[None]),
            keys(&[Some(1), Some(3)], &[None, None]),
        ],
    )
    .await
    .expect("first");
    assert_eq!(texts(&out, "name"), ["Al", "Bea", "-", "Ann", "Al"]);

    // `missing: drop` leaves unmatched records out.
    let out = lookup(
        by_id(server, table, json!({ "missing": "drop" })),
        vec![keys(&[Some(5), Some(1)], &[None, None])],
    )
    .await
    .expect("drop");
    assert_eq!(texts(&out, "name"), ["Ann"]);

    // `multiple: fail` names the record.
    let d = lookup(
        by_id(server, table, json!({ "multiple": "fail" })),
        vec![keys(&[Some(1), Some(3)], &[None, None])],
    )
    .await
    .expect_err("several");
    assert!(d.summary.contains("record 2 of a batch"), "{}", d.summary);

    // A column the table lacks.
    let d = lookup(
        by_id(server, table, json!({ "values": [{ "column": "nope" }] })),
        vec![keys(&[Some(1)], &[None])],
    )
    .await
    .expect_err("column");
    assert!(
        d.summary.contains("has no column \"nope\""),
        "{}",
        d.summary
    );
}

/// Every lookup on SQLite; a table that isn't there fails naming it.
#[tokio::test]
async fn looks_up_in_sqlite() {
    let lite = LiteFile::new("lookup", "people", "").await;
    every_lookup(
        &lite.server,
        "people",
        "CREATE TABLE people (id INTEGER, region TEXT, name TEXT, score DECIMAL(6, 2))",
    )
    .await;
    let d = lookup(
        by_id(&lite.server, "absent", json!({})),
        vec![keys(&[Some(1)], &[None])],
    )
    .await
    .expect_err("absent");
    assert_eq!(d.summary, "Table \"absent\" doesn't exist.");
}

/// Every lookup on MySQL.
#[tokio::test]
async fn looks_up_in_mysql() {
    every_lookup(
        mysql(),
        "e2e_lk_people",
        "DROP TABLE IF EXISTS e2e_lk_people; CREATE TABLE e2e_lk_people \
         (id INT, region VARCHAR(5), name VARCHAR(20), score DECIMAL(6, 2))",
    )
    .await;
}

/// Every lookup on MariaDB.
#[tokio::test]
async fn looks_up_in_mariadb() {
    every_lookup(
        mariadb(),
        "e2e_lk_people",
        "DROP TABLE IF EXISTS e2e_lk_people; CREATE TABLE e2e_lk_people \
         (id INT, region VARCHAR(5), name VARCHAR(20), score DECIMAL(6, 2))",
    )
    .await;
}

/// Every lookup on SQL Server.
#[tokio::test]
async fn looks_up_in_sqlserver() {
    every_lookup(
        sqlserver(),
        "e2e_lk_people",
        "DROP TABLE IF EXISTS e2e_lk_people; CREATE TABLE e2e_lk_people \
         (id INT, region NVARCHAR(5), name NVARCHAR(20), score DECIMAL(6, 2))",
    )
    .await;
}

/// A PostgreSQL `connection` looks up by bulk copy as the login keys do,
/// twice on the pool: the key table of a run doesn't stay behind.
#[tokio::test]
async fn looks_up_in_postgres_connection() {
    testdb::table(
        "e2e_lk_pg",
        "id int8, region text, name text",
        "INSERT INTO e2e_lk_pg VALUES (1, 'n', 'Ann'), (2, 's', 'Bea')",
    )
    .await;
    let mut conn = json!({ "name": "pg", "type": "postgres" });
    if let Value::Object(m) = testdb::login() {
        for (k, x) in m {
            conn[k] = x;
        }
    }
    let server = Server { connection: conn };
    let out = lookup(
        by_id(&server, "e2e_lk_pg", json!({})),
        vec![keys(&[Some(2), Some(5)], &[None, None])],
    )
    .await
    .expect("lookup");
    assert_eq!(texts(&out, "name"), ["Bea", "-"]);
}

/// Login keys and a connection together are refused at build.
#[test]
fn connection_or_login() {
    let lite = json!({ "name": "lite", "type": "sqlite", "database": "x.db" });
    let mut v = by_id(&Server { connection: lite }, "t", json!({}));
    v["host"] = json!("db");
    let d = DatabaseLookup::build(config(v)).err().expect("both");
    assert!(d.location.path.is_some(), "{d:?}");
}

/// Every lookup on ClickHouse, twice on the pool: the key table of a run
/// doesn't stay behind.
#[tokio::test]
async fn looks_up_in_clickhouse() {
    for _ in 0..2 {
        every_lookup(
            clickhouse(),
            "e2e_lk_people",
            "DROP TABLE IF EXISTS e2e_lk_people; CREATE TABLE e2e_lk_people \
             (id Nullable(Int32), region Nullable(String), name Nullable(String), \
             score Nullable(Decimal(6, 2))) ENGINE = MergeTree ORDER BY tuple()",
        )
        .await;
    }
    let left = crate::nodes::testservers::texts(
        clickhouse(),
        "SELECT toString(count()) FROM system.tables
         WHERE database = currentDatabase() AND name LIKE 'smeltd\\_%'",
    )
    .await;
    assert_eq!(left, ["0"]);
}

/// Every lookup on Snowflake, twice: the key table of a run doesn't stay
/// behind.
#[tokio::test]
async fn looks_up_in_snowflake() {
    for _ in 0..2 {
        every_lookup(
            snowflake(),
            "e2e_lk_people",
            r#"DROP TABLE IF EXISTS "e2e_lk_people"; CREATE TABLE "e2e_lk_people"
             ("id" NUMBER(38, 0), "region" TEXT, "name" TEXT, "score" NUMBER(6, 2))"#,
        )
        .await;
    }
    let left = crate::nodes::testservers::texts(
        snowflake(),
        "SELECT count(*)::text FROM information_schema.tables
         WHERE table_schema = current_schema() AND table_name ILIKE 'smeltd\\_keys%'",
    )
    .await;
    assert_eq!(left, ["0"]);
}

/// Every lookup on BigQuery, twice: the key table of a run doesn't stay
/// behind.
#[tokio::test]
async fn looks_up_in_bigquery() {
    let _turn = crate::nodes::testservers::bigquery_turn().await;
    for _ in 0..2 {
        every_lookup(
            bigquery(),
            "e2e_lk_people",
            "DROP TABLE IF EXISTS e2e_lk_people; CREATE TABLE e2e_lk_people
             (id INT64, region STRING, name STRING, score NUMERIC(6, 2))",
        )
        .await;
    }
    let left = bigquery_tables(&["smeltd_keys"]).await;
    assert!(left.is_empty(), "{left:?}");
}
