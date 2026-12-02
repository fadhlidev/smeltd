//! Tests of `table_input` against real MySQL, MariaDB, SQL Server,
//! ClickHouse, Snowflake (fakesnow) and BigQuery (its emulator) servers: one reusable container each, shared by the test binary and
//! started on first use. Tables are named `e2e_ti_*`, unused by any other
//! test, and dropped before they are made.

use arrow_array::cast::AsArray as _;
use arrow_array::types::{
    Date32Type, Decimal128Type, Float64Type, Int64Type, TimestampMicrosecondType,
};
use arrow_array::{Array as _, RecordBatch};
use serde_json::json;
use smeltd_core::ValueType;

use super::*;
use crate::connections::Database;
use crate::nodes::testing::{collect, config};
use crate::nodes::testservers::{
    Server, bigquery, clickhouse, mariadb, mysql, setup, snowflake, sqlserver,
};
use crate::types::value_type;

/// Reads `sql` from `server` with `table_input`.
async fn read(server: &Server, sql: &str) -> RecordBatch {
    let node = TableInput::build(config(
        json!({ "connection": server.connection, "sql": sql }),
    ))
    .expect("build");
    let out = collect(node, Vec::new()).await.expect("read");
    assert_eq!(out.len(), 1, "one batch");
    out.into_iter().next().expect("batch")
}

/// The smeltd types of `b`'s columns.
fn types(b: &RecordBatch) -> Vec<ValueType> {
    b.schema()
        .fields()
        .iter()
        .map(|f| value_type(f).expect("type"))
        .collect()
}

/// Checks the row `(7, 1.5, 12.34, true, 'x', 2024-02-29, 2024-02-29
/// 10:11:12.5)` then a row of nulls, as the expected smeltd types.
fn check_rows(b: &RecordBatch) {
    use ValueType as T;
    assert_eq!(
        types(b),
        [
            T::Integer,
            T::Number,
            T::BigNumber,
            T::Boolean,
            T::String,
            T::Date,
            T::Timestamp
        ]
    );
    assert_eq!(b.num_rows(), 2);
    assert_eq!(b.column(0).as_primitive::<Int64Type>().value(0), 7);
    assert_eq!(b.column(1).as_primitive::<Float64Type>().value(0), 1.5);
    assert_eq!(
        b.column(2).as_primitive::<Decimal128Type>().value(0),
        123_400_000_000
    );
    assert!(b.column(3).as_boolean().value(0));
    assert_eq!(b.column(4).as_string::<i32>().value(0), "x");
    assert_eq!(b.column(5).as_primitive::<Date32Type>().value(0), 19_782);
    assert_eq!(
        b.column(6)
            .as_primitive::<TimestampMicrosecondType>()
            .value(0),
        1_709_201_472_500_000
    );
    for c in b.columns() {
        assert!(c.is_null(1), "{:?}", c.data_type());
    }
}

/// The MySQL-family table every reader test fills.
const MY_SETUP: &str = "DROP TABLE IF EXISTS e2e_ti_types;
    CREATE TABLE e2e_ti_types (id INT, i BIGINT, f DOUBLE, d DECIMAL(10,2), b BOOLEAN,
        s VARCHAR(10), dt DATE, ts DATETIME(6));
    INSERT INTO e2e_ti_types VALUES
        (1, 7, 1.5, 12.34, TRUE, 'x', '2024-02-29', '2024-02-29 10:11:12.5'),
        (2, NULL, NULL, NULL, NULL, NULL, NULL, NULL)";

/// The query reading [`MY_SETUP`] in order.
const MY_READ: &str = "SELECT i, f, d, b, s, dt, ts FROM e2e_ti_types ORDER BY id";

/// MySQL values arrive as their smeltd types.
#[tokio::test]
async fn reads_mysql() {
    setup(mysql(), MY_SETUP).await;
    check_rows(&read(mysql(), MY_READ).await);
}

/// MariaDB values arrive as their smeltd types.
#[tokio::test]
async fn reads_mariadb() {
    setup(mariadb(), MY_SETUP).await;
    check_rows(&read(mariadb(), MY_READ).await);
}

/// SQL Server values arrive as their smeltd types.
#[tokio::test]
async fn reads_sqlserver() {
    setup(
        sqlserver(),
        "DROP TABLE IF EXISTS e2e_ti_types;
         CREATE TABLE e2e_ti_types (id INT, i BIGINT, f FLOAT, d DECIMAL(10,2), b BIT,
             s NVARCHAR(10), dt DATE, ts DATETIME2(6));
         INSERT INTO e2e_ti_types VALUES
             (1, 7, 1.5, 12.34, 1, N'x', '2024-02-29', '2024-02-29 10:11:12.5'),
             (2, NULL, NULL, NULL, NULL, NULL, NULL, NULL)",
    )
    .await;
    check_rows(&read(sqlserver(), MY_READ).await);
}

/// SQL Server `money` and `smallmoney` read as exact big_numbers; a money
/// value too large to read exactly fails the node.
#[tokio::test]
async fn reads_sqlserver_money() {
    setup(
        sqlserver(),
        "DROP TABLE IF EXISTS e2e_ti_money;
         CREATE TABLE e2e_ti_money (id INT, m MONEY, s SMALLMONEY);
         INSERT INTO e2e_ti_money VALUES
             (1, 112589990684.2623, 214748.3647), (2, -0.0001, NULL), (3, NULL, 0.01)",
    )
    .await;
    let b = read(sqlserver(), "SELECT m, s FROM e2e_ti_money ORDER BY id").await;
    assert_eq!(types(&b), [ValueType::BigNumber, ValueType::BigNumber]);
    let text = |c: usize| -> Vec<Option<String>> {
        let a = b.column(c).as_primitive::<Decimal128Type>();
        (0..a.len())
            .map(|i| a.is_valid(i).then(|| a.value_as_string(i)))
            .collect()
    };
    assert_eq!(
        text(0),
        [
            Some("112589990684.2623000000".to_owned()),
            Some("-0.0001000000".to_owned()),
            None
        ]
    );
    assert_eq!(
        text(1),
        [
            Some("214748.3647000000".to_owned()),
            None,
            Some("0.0100000000".to_owned())
        ]
    );
    let node = TableInput::build(config(json!({ "connection": sqlserver().connection,
        "sql": "SELECT CAST(922337203685477.5807 AS MONEY) AS m" })))
    .expect("build");
    let d = collect(node, Vec::new()).await.expect_err("too large");
    assert_eq!(d.summary, "Column \"m\" of record 1 could not be read.");
}

/// `connection test` and `schema` work on every server.
#[tokio::test]
async fn probes_every_server() {
    setup(
        mysql(),
        "DROP TABLE IF EXISTS e2e_ti_probe; CREATE TABLE e2e_ti_probe (d DECIMAL(10,2))",
    )
    .await;
    for server in [mysql(), mariadb(), sqlserver(), clickhouse(), snowflake()] {
        let conn = serde_json::from_value(server.connection.clone()).expect("connection");
        let db = Database::open(&conn).expect("open");
        assert!(!db.version().await.expect("version").is_empty());
        let cols = db.columns().await.expect("columns");
        if server.connection["type"] == "mysql" {
            let c = cols
                .iter()
                .find(|c| c.table == "e2e_ti_probe" && c.column == "d")
                .expect("column d");
            assert_eq!(c.value_type, Some(ValueType::BigNumber), "{c:?}");
        }
        db.close().await;
    }
}

/// ClickHouse values arrive as their smeltd types; a `;` at the end of
/// the query is fine.
#[tokio::test]
async fn reads_clickhouse() {
    setup(
        clickhouse(),
        "DROP TABLE IF EXISTS e2e_ti_types;
         CREATE TABLE e2e_ti_types (id Int32, i Nullable(Int8), f Nullable(Float32),
             d Nullable(Decimal(10, 2)), b Nullable(Bool), s Nullable(String),
             dt Nullable(Date), ts Nullable(DateTime64(3, 'UTC'))) ENGINE = MergeTree ORDER BY id;
         INSERT INTO e2e_ti_types VALUES
             (1, 7, 1.5, 12.34, true, 'x', '2024-02-29', '2024-02-29 10:11:12.5'),
             (2, NULL, NULL, NULL, NULL, NULL, NULL, NULL)",
    )
    .await;
    check_rows(&read(clickhouse(), &format!("{MY_READ};")).await);
}

/// ClickHouse types beyond the common ones: big and unsigned integers,
/// composite values as JSON, the rest as text.
#[tokio::test]
async fn reads_clickhouse_wide_types() {
    let b = read(
        clickhouse(),
        "SELECT toUInt64(5) AS u, toInt128(-3) AS big, [1, 2] AS arr, \
         map('k', 1) AS m, toUUID('00000000-0000-0000-0000-000000000001') AS id, \
         toDateTime('2024-01-02 03:04:05', 'UTC') AS t",
    )
    .await;
    use ValueType as T;
    assert_eq!(
        types(&b),
        [
            T::Integer,
            T::BigNumber,
            T::Json,
            T::Json,
            T::String,
            T::Timestamp
        ]
    );
    assert_eq!(b.column(0).as_primitive::<Int64Type>().value(0), 5);
    assert_eq!(
        b.column(1)
            .as_primitive::<Decimal128Type>()
            .value_as_string(0),
        "-3.0000000000"
    );
    assert_eq!(b.column(2).as_string::<i32>().value(0), "[1,2]");
    assert_eq!(b.column(3).as_string::<i32>().value(0), r#"{"k":1}"#);
    assert_eq!(
        b.column(4).as_string::<i32>().value(0),
        "00000000-0000-0000-0000-000000000001"
    );
    assert_eq!(
        b.column(5)
            .as_primitive::<TimestampMicrosecondType>()
            .value(0),
        1_704_164_645_000_000
    );
}

/// Values smeltd can't keep exactly fail the node naming the column;
/// repeated names and bad SQL fail before reading.
#[tokio::test]
async fn clickhouse_refuses_lossy_reads() {
    let fail = |sql: &str| {
        let node = TableInput::build(config(
            json!({ "connection": clickhouse().connection, "sql": sql }),
        ))
        .expect("build");
        collect(node, Vec::new())
    };
    for sql in [
        "SELECT toUInt64(18446744073709551615) AS u",
        "SELECT toDecimal64(1.123456789012, 12) AS d",
        "SELECT toDateTime64('2024-01-01 00:00:00.1234567', 7, 'UTC') AS t",
    ] {
        let d = fail(sql).await.expect_err(sql);
        assert!(!d.summary.is_empty(), "{sql}");
    }
    let d = fail("SELECT a, a FROM (SELECT 1 AS a)")
        .await
        .expect_err("twice");
    assert!(
        d.summary.starts_with("Two columns are named \"a\""),
        "{}",
        d.summary
    );
    let d = fail("SELEC 1").await.expect_err("syntax");
    assert!(!d.summary.is_empty());
}

/// Snowflake values arrive as their smeltd types, across result
/// partitions too; a `;` at the end of the query is fine.
#[tokio::test]
async fn reads_snowflake() {
    setup(
        snowflake(),
        "DROP TABLE IF EXISTS e2e_ti_types;
         CREATE TABLE e2e_ti_types (id INT, i BIGINT, f FLOAT, d NUMBER(10, 2), b BOOLEAN,
             s VARCHAR(10), dt DATE, ts TIMESTAMP_NTZ(6));
         INSERT INTO e2e_ti_types VALUES
             (1, 7, 1.5, 12.34, TRUE, 'x', '2024-02-29', '2024-02-29 10:11:12.5'),
             (2, NULL, NULL, NULL, NULL, NULL, NULL, NULL)",
    )
    .await;
    check_rows(&read(snowflake(), &format!("{MY_READ};")).await);
    let node = TableInput::build(config(json!({ "connection": snowflake().connection,
        "sql": "SELECT range AS n FROM range(25000)" })))
    .expect("build");
    let out = collect(node, Vec::new()).await.expect("read");
    let rows: usize = out.iter().map(RecordBatch::num_rows).sum();
    assert_eq!(rows, 25_000, "every partition");
}

/// Snowflake types beyond the common ones: JSON, binary, time, zoned
/// timestamps.
#[tokio::test]
async fn reads_snowflake_wide_types() {
    let b = read(
        snowflake(),
        "SELECT parse_json('{\"k\": 1}') AS v, to_binary('00FF', 'HEX') AS bin, \
         '01:02:03'::time AS t, '2024-01-02 03:04:05+00:00'::timestamp_tz AS tz",
    )
    .await;
    use ValueType as T;
    assert_eq!(types(&b), [T::Json, T::Binary, T::String, T::Timestamp]);
    let json: serde_json::Value =
        serde_json::from_str(b.column(0).as_string::<i32>().value(0)).expect("json");
    assert_eq!(json, json!({ "k": 1 }));
    assert_eq!(b.column(1).as_binary::<i32>().value(0), [0, 255]);
    assert_eq!(
        b.column(3)
            .as_primitive::<TimestampMicrosecondType>()
            .value(0),
        1_704_164_645_000_000
    );
}

/// Values smeltd can't keep exactly fail the node; bad SQL fails before
/// reading.
#[tokio::test]
async fn snowflake_refuses_lossy_reads() {
    let fail = |sql: &str| {
        let node = TableInput::build(config(
            json!({ "connection": snowflake().connection, "sql": sql }),
        ))
        .expect("build");
        collect(node, Vec::new())
    };
    let d = fail("SELECT 1.123456789012::number(20, 12) AS d")
        .await
        .expect_err("lossy");
    assert!(!d.summary.is_empty());
    let d = fail("SELEC 1").await.expect_err("syntax");
    assert!(!d.summary.is_empty());
}

/// BigQuery values arrive as their smeltd types, across batches too.
#[tokio::test]
async fn reads_bigquery() {
    let _turn = crate::nodes::testservers::bigquery_turn().await;
    setup(
        bigquery(),
        "DROP TABLE IF EXISTS e2e_ti_types;
         CREATE TABLE e2e_ti_types (id INT64, i INT64, f FLOAT64, d NUMERIC(10, 2), b BOOL,
             s STRING(10), dt DATE, ts TIMESTAMP);
         INSERT INTO e2e_ti_types VALUES
             (1, 7, 1.5, 12.34, TRUE, 'x', '2024-02-29', '2024-02-29 10:11:12.5+00'),
             (2, NULL, NULL, NULL, NULL, NULL, NULL, NULL)",
    )
    .await;
    check_rows(&read(bigquery(), MY_READ).await);
    let node = TableInput::build(config(json!({ "connection": bigquery().connection,
        "sql": "SELECT n FROM UNNEST(GENERATE_ARRAY(1, 25000)) AS n" })))
    .expect("build");
    let out = collect(node, Vec::new()).await.expect("read");
    let rows: usize = out.iter().map(RecordBatch::num_rows).sum();
    assert_eq!(rows, 25_000, "every row");
}

/// BigQuery types beyond the common ones: JSON, bytes, time, civil
/// datetimes, lists and records.
#[tokio::test]
async fn reads_bigquery_wide_types() {
    let _turn = crate::nodes::testservers::bigquery_turn().await;
    let b = read(
        bigquery(),
        "SELECT JSON '{\"k\": 1}' AS v, FROM_HEX('00ff') AS bin, TIME '01:02:03' AS t, \
         DATETIME '2024-01-02 03:04:05' AS dt, [1, 2] AS a, STRUCT(1 AS x, 'y' AS s) AS r",
    )
    .await;
    use ValueType as T;
    assert_eq!(
        types(&b),
        [
            T::Json,
            T::Binary,
            T::String,
            T::Timestamp,
            T::Json,
            T::Json
        ]
    );
    let json = |i: usize| -> serde_json::Value {
        serde_json::from_str(b.column(i).as_string::<i32>().value(0)).expect("json")
    };
    assert_eq!(json(0), json!({ "k": 1 }));
    assert_eq!(b.column(1).as_binary::<i32>().value(0), [0, 255]);
    assert_eq!(b.column(2).as_string::<i32>().value(0), "01:02:03");
    assert_eq!(
        b.column(3)
            .as_primitive::<TimestampMicrosecondType>()
            .value(0),
        1_704_164_645_000_000
    );
    assert_eq!(json(4), json!(["1", "2"]));
    assert_eq!(json(5), json!({ "x": "1", "s": "y" }));
}

/// BigQuery values smeltd can't keep exactly fail the node; bad SQL fails
/// before reading.
#[tokio::test]
async fn bigquery_refuses_lossy_reads() {
    let _turn = crate::nodes::testservers::bigquery_turn().await;
    let fail = |sql: &str| {
        let node = TableInput::build(config(
            json!({ "connection": bigquery().connection, "sql": sql }),
        ))
        .expect("build");
        collect(node, Vec::new())
    };
    let d = fail("SELECT CAST('1.12345678901' AS BIGNUMERIC) AS d")
        .await
        .expect_err("lossy");
    assert!(!d.summary.is_empty());
    let d = fail("SELEC 1").await.expect_err("syntax");
    assert!(!d.summary.is_empty());
}
