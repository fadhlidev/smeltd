//! Tests of `table_output` against real MySQL, MariaDB, SQL Server,
//! ClickHouse, Snowflake (fakesnow) and BigQuery (its emulator) servers (the shared reusable containers). Tables are named `e2e_to_*`,
//! unused by any other test, and dropped before they are made.

use std::sync::Arc;

use arrow_array::{
    ArrayRef, BinaryArray, BooleanArray, Date32Array, Decimal128Array, Float64Array, Int64Array,
    RecordBatch, StringArray, TimestampMicrosecondArray,
};
use serde_json::json;

use super::connection_tests::to;
use super::tests::{people, plain, write};
use crate::nodes::testservers::{
    Server, bigquery, clickhouse, mariadb, mysql, setup, snowflake, sqlserver, texts,
};
use crate::pipeline::BATCH_ROWS;
use crate::types;

/// A batch of one row of every smeltd type and one row of nulls.
fn every_type() -> RecordBatch {
    let dec = Decimal128Array::from(vec![Some(123_450_000_000), None])
        .with_precision_and_scale(types::DECIMAL_PRECISION, types::DEFAULT_SCALE)
        .expect("decimal");
    let ts = TimestampMicrosecondArray::from(vec![Some(1_700_000_000_123_456), None])
        .with_timezone(types::TIMESTAMP_TZ);
    plain(vec![
        (
            "i",
            Arc::new(Int64Array::from(vec![Some(7), None])) as ArrayRef,
        ),
        ("f", Arc::new(Float64Array::from(vec![Some(1.5), None]))),
        ("d", Arc::new(dec)),
        ("b", Arc::new(BooleanArray::from(vec![Some(true), None]))),
        ("s", Arc::new(StringArray::from(vec![Some("hé"), None]))),
        ("dt", Arc::new(Date32Array::from(vec![Some(19_000), None]))),
        ("ts", Arc::new(ts)),
        (
            "bin",
            Arc::new(BinaryArray::from(vec![Some(&b"\x00\x01"[..]), None])),
        ),
    ])
}

/// `n` people in batches, ids `0..n`.
fn many(n: usize) -> Vec<RecordBatch> {
    let ids: Vec<i64> = (0..i64::try_from(n).expect("fits")).collect();
    let names: Vec<Option<&str>> = (0..n).map(|_| Some("x")).collect();
    ids.chunks(BATCH_ROWS)
        .zip(names.chunks(BATCH_ROWS))
        .map(|(i, s)| people(i, s))
        .collect()
}

/// Writes every type, many rows (more than one statement holds), and a
/// truncate undone by a failure, into a MySQL-family server.
async fn mysql_family(server: &Server, tag: &str) {
    let types_t = format!("e2e_to_types_{tag}");
    setup(
        server,
        &format!(
            "DROP TABLE IF EXISTS {types_t};
             CREATE TABLE {types_t} (i BIGINT, f DOUBLE, d DECIMAL(10,2), b BOOLEAN,
                 s VARCHAR(10), dt DATE, ts DATETIME(6), bin VARBINARY(4));"
        ),
    )
    .await;
    let out = write(to(server, &types_t, json!({})), vec![every_type()])
        .await
        .expect("written");
    assert_eq!(out.iter().map(RecordBatch::num_rows).sum::<usize>(), 2);
    let got = texts(
        server,
        &format!(
            "SELECT CAST(CONCAT_WS('|', i, f, d, b, s, dt, ts, HEX(bin)) AS CHAR)
             FROM {types_t} WHERE i IS NOT NULL"
        ),
    )
    .await;
    assert_eq!(
        got,
        ["7|1.5|12.35|1|hé|2022-01-08|2023-11-14 22:13:20.123456|0001"]
    );
    let many_t = format!("e2e_to_many_{tag}");
    setup(
        server,
        &format!(
            "DROP TABLE IF EXISTS {many_t};
             CREATE TABLE {many_t} (id BIGINT NOT NULL, name VARCHAR(5));
             INSERT INTO {many_t} VALUES (-1, 'old');"
        ),
    )
    .await;
    let cfg = to(server, &many_t, json!({ "truncate": true }));
    let nulls = plain(vec![
        (
            "id",
            Arc::new(Int64Array::from(vec![None::<i64>])) as ArrayRef,
        ),
        ("name", Arc::new(StringArray::from(vec![Some("x")]))),
    ]);
    let mut bad = many(10);
    bad.push(nulls);
    write(cfg.clone(), bad).await.expect_err("not null");
    let count = format!("SELECT CAST(CONCAT(COUNT(*), '/', SUM(id)) AS CHAR) FROM {many_t}");
    assert_eq!(texts(server, &count).await, ["1/-1"]);
    let n = BATCH_ROWS * 2 + 3;
    write(cfg, many(n)).await.expect("written");
    let sum: usize = (0..n).sum();
    assert_eq!(texts(server, &count).await, [format!("{n}/{sum}")]);
}

/// MySQL takes every type, many rows, and rolls back a failure.
#[tokio::test]
async fn writes_to_mysql() {
    mysql_family(mysql(), "my").await;
}

/// MariaDB takes every type, many rows, and rolls back a failure.
#[tokio::test]
async fn writes_to_mariadb() {
    mysql_family(mariadb(), "maria").await;
}

/// SQL Server takes every type, more rows than one statement's
/// parameters, and rolls back a failure, truncate included.
#[tokio::test]
async fn writes_to_sqlserver() {
    let server = sqlserver();
    setup(
        server,
        "DROP TABLE IF EXISTS e2e_to_types;
         CREATE TABLE e2e_to_types (i BIGINT, f FLOAT, d DECIMAL(10,2), b BIT,
             s NVARCHAR(10), dt DATE, ts DATETIME2(6), bin VARBINARY(4));
         DROP TABLE IF EXISTS e2e_to_many;
         CREATE TABLE e2e_to_many (id BIGINT NOT NULL, name NVARCHAR(5));
         INSERT INTO e2e_to_many VALUES (-1, 'old');",
    )
    .await;
    write(to(server, "e2e_to_types", json!({})), vec![every_type()])
        .await
        .expect("written");
    let got = texts(
        server,
        "SELECT CONCAT_WS('|', i, f, d, b, s, dt, CONVERT(VARCHAR(30), ts, 121),
             CONVERT(VARCHAR(10), bin, 2)) FROM e2e_to_types WHERE i IS NOT NULL",
    )
    .await;
    assert_eq!(
        got,
        ["7|1.5|12.35|1|hé|2022-01-08|2023-11-14 22:13:20.123456|0001"]
    );
    let cfg = to(server, "e2e_to_many", json!({ "truncate": true }));
    let nulls = plain(vec![
        (
            "id",
            Arc::new(Int64Array::from(vec![None::<i64>])) as ArrayRef,
        ),
        ("name", Arc::new(StringArray::from(vec![Some("x")]))),
    ]);
    let mut bad = many(10);
    bad.push(nulls);
    write(cfg.clone(), bad).await.expect_err("not null");
    let count = "SELECT CONCAT(COUNT(*), '/', SUM(id)) FROM e2e_to_many";
    assert_eq!(texts(server, count).await, ["1/-1"]);
    let n = BATCH_ROWS + 5;
    write(cfg, many(n)).await.expect("written");
    let sum: usize = (0..n).sum();
    assert_eq!(texts(server, count).await, [format!("{n}/{sum}")]);
}

/// ClickHouse takes every type and many rows; a value its column can't
/// hold, or a null for a column that can't be null, fails the node (rows
/// written before stay: ClickHouse has no transactions).
#[tokio::test]
async fn writes_to_clickhouse() {
    let server = clickhouse();
    setup(
        server,
        "DROP TABLE IF EXISTS e2e_to_types;
         CREATE TABLE e2e_to_types (i Nullable(Int64), f Nullable(Float64),
             d Nullable(Decimal(10, 3)), b Nullable(Bool), s Nullable(String), dt Nullable(Date),
             ts Nullable(DateTime64(6, 'UTC')), bin Nullable(String))
             ENGINE = MergeTree ORDER BY tuple();
         DROP TABLE IF EXISTS e2e_to_many;
         CREATE TABLE e2e_to_many (id Int64, name Nullable(String))
             ENGINE = MergeTree ORDER BY id;
         INSERT INTO e2e_to_many VALUES (-1, 'old');
         DROP TABLE IF EXISTS e2e_to_small;
         CREATE TABLE e2e_to_small (id Int8, name Nullable(String), d Decimal(5, 1))
             ENGINE = MergeTree ORDER BY id",
    )
    .await;
    write(to(server, "e2e_to_types", json!({})), vec![every_type()])
        .await
        .expect("written");
    let got = texts(
        server,
        "SELECT concatWithSeparator('|', toString(i), toString(f), toString(d), toString(b),
             s, toString(dt), toString(ts), hex(bin)) FROM e2e_to_types WHERE i IS NOT NULL",
    )
    .await;
    assert_eq!(
        got,
        ["7|1.5|12.345|true|hé|2022-01-08|2023-11-14 22:13:20.123456|0001"]
    );
    let nulls = texts(
        server,
        "SELECT toString(countIf(isNull(f) AND isNull(d) AND isNull(ts) AND isNull(bin)))
         FROM e2e_to_types WHERE i IS NULL",
    )
    .await;
    assert_eq!(nulls, ["1"]);

    let cfg = to(server, "e2e_to_many", json!({ "truncate": true }));
    let null_id = plain(vec![
        (
            "id",
            Arc::new(Int64Array::from(vec![None::<i64>])) as ArrayRef,
        ),
        ("name", Arc::new(StringArray::from(vec![Some("x")]))),
    ]);
    write(cfg.clone(), vec![null_id])
        .await
        .expect_err("not null");
    let n = BATCH_ROWS * 2 + 3;
    write(cfg, many(n)).await.expect("written");
    let sum: usize = (0..n).sum();
    let count = "SELECT concat(toString(count()), '/', toString(sum(id))) FROM e2e_to_many";
    assert_eq!(texts(server, count).await, [format!("{n}/{sum}")]);

    let small = to(server, "e2e_to_small", json!({}));
    let d = write(small.clone(), vec![people(&[1, 300], &[None, None])])
        .await
        .expect_err("too big");
    let detail = d.detail.unwrap_or_default();
    assert!(detail.contains("Int8"), "{detail}");
    let rows = "SELECT toString(count()) FROM e2e_to_small";
    assert_eq!(texts(server, rows).await, ["0"]);
}

/// Snowflake takes every type and many rows; a value its column can't
/// hold exactly fails the node naming the field (rows written before
/// stay: there is no transaction).
#[tokio::test]
async fn writes_to_snowflake() {
    let server = snowflake();
    setup(
        server,
        r#"DROP TABLE IF EXISTS "e2e_to_types";
         CREATE TABLE "e2e_to_types" ("i" NUMBER(38, 0), "f" FLOAT, "d" NUMBER(10, 3),
             "b" BOOLEAN, "s" VARCHAR(10), "dt" DATE, "ts" TIMESTAMP_NTZ(6), "bin" BINARY);
         DROP TABLE IF EXISTS "e2e_to_many";
         CREATE TABLE "e2e_to_many" ("id" NUMBER(38, 0) NOT NULL, "name" TEXT);
         INSERT INTO "e2e_to_many" VALUES (-1, 'old');
         DROP TABLE IF EXISTS "e2e_to_small";
         CREATE TABLE "e2e_to_small" ("id" NUMBER(2, 0), "name" VARCHAR(1))"#,
    )
    .await;
    write(to(server, "e2e_to_types", json!({})), vec![every_type()])
        .await
        .expect("written");
    let got = texts(
        server,
        r#"SELECT "i" || '|' || "f" || '|' || "d" || '|' || "b" || '|' || "s" || '|' || "dt"
             || '|' || "ts" || '|' || hex_encode("bin")
         FROM "e2e_to_types" WHERE "i" IS NOT NULL"#,
    )
    .await;
    assert_eq!(
        got,
        ["7|1.5|12.345|true|hé|2022-01-08|2023-11-14 22:13:20.123456|0001"]
    );
    let nulls = texts(
        server,
        r#"SELECT count(*)::text FROM "e2e_to_types"
         WHERE "i" IS NULL AND "f" IS NULL AND "d" IS NULL AND "ts" IS NULL AND "bin" IS NULL"#,
    )
    .await;
    assert_eq!(nulls, ["1"]);

    let cfg = to(server, "e2e_to_many", json!({ "truncate": true }));
    let n = BATCH_ROWS * 2 + 3;
    write(cfg, many(n)).await.expect("written");
    let sum: usize = (0..n).sum();
    let count = r#"SELECT count(*) || '/' || sum("id")::number(38, 0) FROM "e2e_to_many""#;
    assert_eq!(texts(server, count).await, [format!("{n}/{sum}")]);

    let small = to(server, "e2e_to_small", json!({}));
    let d = write(small, vec![people(&[1, 2], &[Some("a"), Some("bc")])])
        .await
        .expect_err("too long");
    let detail = d.detail.unwrap_or_default();
    assert!(
        detail.contains("A value of field \"name\" doesn't fit column type VARCHAR(1)"),
        "{detail}"
    );
    let rows = r#"SELECT count(*)::text FROM "e2e_to_small""#;
    assert_eq!(texts(server, rows).await, ["0"]);
}

/// BigQuery takes every type and many rows; a value its column can't
/// hold exactly fails the node naming the field (rows written before
/// stay: there is no transaction).
#[tokio::test]
async fn writes_to_bigquery() {
    let _turn = crate::nodes::testservers::bigquery_turn().await;
    let server = bigquery();
    setup(
        server,
        "DROP TABLE IF EXISTS e2e_to_types;
         CREATE TABLE e2e_to_types (i INT64, f FLOAT64, d BIGNUMERIC,
             b BOOL, s STRING, dt DATE, ts TIMESTAMP, bin BYTES);
         DROP TABLE IF EXISTS e2e_to_many;
         CREATE TABLE e2e_to_many (id INT64 NOT NULL, name STRING);
         INSERT INTO e2e_to_many VALUES (-1, 'old');
         DROP TABLE IF EXISTS e2e_to_small;
         CREATE TABLE e2e_to_small (id INT64, d NUMERIC)",
    )
    .await;
    write(to(server, "e2e_to_types", json!({})), vec![every_type()])
        .await
        .expect("written");
    let got = texts(
        server,
        "SELECT CONCAT(CAST(i AS STRING), '|', CAST(f AS STRING), '|', CAST(d AS STRING), '|',
             CAST(b AS STRING), '|', s, '|', CAST(dt AS STRING), '|',
             FORMAT_TIMESTAMP('%F %H:%M:%E6S', ts), '|', TO_HEX(bin))
         FROM e2e_to_types WHERE i IS NOT NULL",
    )
    .await;
    assert_eq!(
        got,
        ["7|1.5|12.345|true|hé|2022-01-08|2023-11-14 22:13:20.123456|0001"]
    );
    let nulls = texts(
        server,
        "SELECT CAST(COUNT(*) AS STRING) FROM e2e_to_types
         WHERE i IS NULL AND f IS NULL AND d IS NULL AND ts IS NULL AND bin IS NULL",
    )
    .await;
    assert_eq!(nulls, ["1"]);

    let cfg = to(server, "e2e_to_many", json!({ "truncate": true }));
    let n = BATCH_ROWS * 2 + 3;
    write(cfg, many(n)).await.expect("written");
    let sum: usize = (0..n).sum();
    let count = "SELECT CONCAT(CAST(COUNT(*) AS STRING), '/', CAST(SUM(id) AS STRING))
        FROM e2e_to_many";
    assert_eq!(texts(server, count).await, [format!("{n}/{sum}")]);

    let tiny = Decimal128Array::from(vec![Some(1)])
        .with_precision_and_scale(types::DECIMAL_PRECISION, types::DEFAULT_SCALE)
        .expect("decimal");
    let small = to(server, "e2e_to_small", json!({}));
    let batch = plain(vec![
        ("id", Arc::new(Int64Array::from(vec![Some(1)])) as ArrayRef),
        ("d", Arc::new(tiny)),
    ]);
    let d = write(small, vec![batch]).await.expect_err("too precise");
    let detail = d.detail.unwrap_or_default();
    assert!(
        detail.contains("A value of field \"d\" doesn't fit column type NUMERIC"),
        "{detail}"
    );
    let rows = "SELECT CAST(COUNT(*) AS STRING) FROM e2e_to_small";
    assert_eq!(texts(server, rows).await, ["0"]);
}
