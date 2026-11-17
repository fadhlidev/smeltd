//! Tests of `table_input`: config checks, type mapping, and reading from a
//! real PostgreSQL server in a container.

use arrow_array::cast::AsArray as _;
use arrow_array::types::{
    Date32Type, Decimal128Type, Float64Type, Int64Type, TimestampMicrosecondType,
};
use arrow_array::{Array as _, RecordBatch};
use arrow_schema::DataType;
use serde_json::json;
use smeltd_core::{Diagnostic, ValueType};
use sqlx::types::BigDecimal;

use super::columns::{Kind, decimal};
use super::testdb;
use super::*;
use crate::nodes::testing::{collect, config, io};
use crate::pipeline::BATCH_ROWS;
use crate::types::{TYPE_KEY, value_type};

/// Builds from JSON.
fn build(v: serde_json::Value) -> Result<Box<dyn Node>, Diagnostic> {
    TableInput::build(config(v))
}

/// Runs a node reading `sql` from the test server as a source.
async fn read(sql: &str) -> Result<Vec<RecordBatch>, Diagnostic> {
    collect(build(testdb::config(sql)).expect("build"), Vec::new()).await
}

/// A config that's valid but points at nothing; for build checks only.
fn offline() -> serde_json::Value {
    json!({ "host": "db", "database": "d", "user": "u", "password": "pw-7f3a", "sql": "SELECT 1" })
}

/// `offline()` with `key` set to `value`.
fn offline_with(key: &str, value: serde_json::Value) -> serde_json::Value {
    let mut v = offline();
    v[key] = value;
    v
}

/// The error a build fails with.
fn build_err(v: serde_json::Value) -> Diagnostic {
    build(v).err().expect("build error")
}

/// Total records in `batches`.
fn rows(batches: &[RecordBatch]) -> usize {
    batches.iter().map(RecordBatch::num_rows).sum()
}

/// Blank names and port 0 are refused at their key.
#[test]
fn checks_config() {
    for key in ["host", "database", "user", "sql"] {
        let d = build_err(offline_with(key, json!("  ")));
        assert_eq!(d.summary, format!("\"{key}\" can't be empty."));
        assert_eq!(d.location.path.expect("path").to_string(), key);
    }
    let d = build_err(offline_with("port", json!(0)));
    assert!(d.summary.contains("\"port\""), "{}", d.summary);
    assert!(build(offline()).is_ok());
}

/// Unknown keys and unknown ssl modes are refused by the config itself.
#[test]
fn refuses_unknown_keys_and_modes() {
    let bad: Result<TableInputConfig, _> =
        serde_json::from_value(offline_with("pasword", json!("x")));
    assert!(bad.is_err());
    let bad: Result<TableInputConfig, _> =
        serde_json::from_value(offline_with("sslmode", json!("sometimes")));
    assert!(bad.is_err());
    let ok: TableInputConfig =
        serde_json::from_value(offline_with("sslmode", json!("verify-full"))).expect("mode");
    assert_eq!(ok.sslmode, SslMode::VerifyFull);
    assert_eq!(ok.port, 5432);
}

/// Every ssl mode maps to the driver's mode of the same name.
#[test]
fn maps_ssl_modes() {
    for (m, want) in [
        (SslMode::Disable, "Disable"),
        (SslMode::Allow, "Allow"),
        (SslMode::Prefer, "Prefer"),
        (SslMode::Require, "Require"),
        (SslMode::VerifyCa, "VerifyCa"),
        (SslMode::VerifyFull, "VerifyFull"),
    ] {
        assert_eq!(format!("{:?}", PgSslMode::from(m)), want);
    }
}

/// The password never shows in the config's `Debug`.
#[test]
fn debug_hides_password() {
    let c: TableInputConfig = serde_json::from_value(offline()).expect("config");
    let text = format!("{c:?}");
    assert!(!text.contains("pw-7f3a"), "{text}");
    assert!(text.contains("password: Some(\"***\")"), "{text}");
}

/// Type names map to kinds and smeltd types; others are refused.
#[test]
fn maps_types() {
    for (name, ty) in [
        ("INT2", ValueType::Integer),
        ("INT4", ValueType::Integer),
        ("INT8", ValueType::Integer),
        ("FLOAT4", ValueType::Number),
        ("FLOAT8", ValueType::Number),
        ("BOOL", ValueType::Boolean),
        ("TEXT", ValueType::String),
        ("VARCHAR", ValueType::String),
        ("CHAR", ValueType::String),
        ("NAME", ValueType::String),
        ("UUID", ValueType::String),
        ("JSON", ValueType::Json),
        ("JSONB", ValueType::Json),
        ("NUMERIC", ValueType::BigNumber),
        ("DATE", ValueType::Date),
        ("TIMESTAMP", ValueType::Timestamp),
        ("TIMESTAMPTZ", ValueType::Timestamp),
        ("BYTEA", ValueType::Binary),
    ] {
        assert_eq!(Kind::of(name).map(Kind::value_type), Some(ty), "{name}");
    }
    assert_eq!(Kind::of("INTERVAL"), None);
    assert_eq!(Kind::of("INT4[]"), None);
}

/// Decimals keep every digit or fail; they are never rounded.
#[test]
fn converts_decimals() {
    let d = |s: &str| s.parse::<BigDecimal>().expect("decimal");
    assert_eq!(decimal(&d("12.5")), Ok(125_000_000_000));
    assert_eq!(decimal(&d("-0.0000000001")), Ok(-1));
    assert_eq!(decimal(&d("0")), Ok(0));
    let e = decimal(&d("0.00000000001")).expect_err("too fine");
    assert!(e.contains("digits after the point"), "{e}");
    let e = decimal(&d("1e30")).expect_err("too big");
    assert!(e.contains("38 digits"), "{e}");
}

/// An unreachable server fails the run naming the server, not the password.
#[tokio::test]
async fn unreachable_server_fails() {
    // Port 1 on loopback: nothing listens there, so the refusal is quick.
    let v = json!({ "host": "127.0.0.1", "port": 1, "database": "d", "user": "u",
                    "password": "pw-7f3a", "sslmode": "disable", "sql": "SELECT 1" });
    let d = collect(build(v).expect("build"), Vec::new())
        .await
        .expect_err("no server");
    assert_eq!(
        d.summary,
        "Could not connect to the database at 127.0.0.1:1."
    );
    assert!(!format!("{d:?}").contains("pw-7f3a"));
}

/// A wrong password fails the run without quoting it.
#[tokio::test]
async fn wrong_password_fails() {
    let mut v = testdb::config("SELECT 1");
    v["password"] = json!("wrong-pw-91c2");
    let d = collect(build(v).expect("build"), Vec::new())
        .await
        .expect_err("refused");
    let (host, port) = testdb::address();
    assert_eq!(
        d.summary,
        format!("Could not connect to the database at {host}:{port}.")
    );
    let text = format!("{d:?}");
    assert!(!text.contains("wrong-pw-91c2"), "{text}");
    assert!(!text.contains(testdb::password()), "{text}");
}

/// Every supported column type arrives as its smeltd type, nulls as nulls.
#[tokio::test]
async fn reads_every_type() {
    testdb::seed(
        "DROP TABLE IF EXISTS ti_types;
         CREATE TABLE ti_types (
           i2 int2, i4 int4, i8 int8, f4 float4, f8 float8, b bool, t text,
           v varchar(10), c char(3), u uuid, j json, jb jsonb, n numeric(12, 3),
           d date, ts timestamp, tz timestamptz, by bytea);
         INSERT INTO ti_types VALUES
           (1, 2, 3, 1.5, 2.25, true, 'tx', 'vc', 'ab',
            '6f1c2a3e-0b4d-4e5f-8a9b-0c1d2e3f4a5b', '{\"a\": 1}', '{\"b\": [2]}', 123.456,
            '2024-02-29', '2024-02-29 10:11:12.5', '2024-02-29 10:11:12+02', '\\x0102'),
           (NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
            NULL, NULL, NULL, NULL, NULL);",
    )
    .await;
    let out = read("SELECT * FROM ti_types ORDER BY i2 NULLS LAST")
        .await
        .expect("read");
    assert_eq!(out.len(), 1);
    let b = &out[0];
    assert_eq!(b.num_rows(), 2);
    let s = b.schema();
    let types: Vec<_> = s
        .fields()
        .iter()
        .map(|f| value_type(f).expect("type"))
        .collect();
    use ValueType as T;
    assert_eq!(
        types,
        [
            T::Integer,
            T::Integer,
            T::Integer,
            T::Number,
            T::Number,
            T::Boolean,
            T::String,
            T::String,
            T::String,
            T::String,
            T::Json,
            T::Json,
            T::BigNumber,
            T::Date,
            T::Timestamp,
            T::Timestamp,
            T::Binary
        ]
    );
    assert_eq!(
        s.field(10).metadata().get(TYPE_KEY).map(String::as_str),
        Some("json")
    );
    let int = |i: usize| b.column(i).as_primitive::<Int64Type>().value(0);
    assert_eq!((int(0), int(1), int(2)), (1, 2, 3));
    let float = |i: usize| b.column(i).as_primitive::<Float64Type>().value(0);
    assert_eq!((float(3), float(4)), (1.5, 2.25));
    assert!(b.column(5).as_boolean().value(0));
    let text = |i: usize| b.column(i).as_string::<i32>().value(0).to_owned();
    assert_eq!(text(6), "tx");
    assert_eq!(text(7), "vc");
    assert_eq!(text(8), "ab ");
    assert_eq!(text(9), "6f1c2a3e-0b4d-4e5f-8a9b-0c1d2e3f4a5b");
    assert_eq!(text(10), "{\"a\": 1}");
    assert_eq!(text(11), "{\"b\": [2]}");
    assert_eq!(
        b.column(12).data_type(),
        &DataType::Decimal128(38, crate::types::DEFAULT_SCALE)
    );
    assert_eq!(
        b.column(12).as_primitive::<Decimal128Type>().value(0),
        1_234_560_000_000
    );
    // 2024-02-29 is day 19 782 since 1970-01-01.
    assert_eq!(b.column(13).as_primitive::<Date32Type>().value(0), 19_782);
    let ts = |i: usize| {
        b.column(i)
            .as_primitive::<TimestampMicrosecondType>()
            .value(0)
    };
    assert_eq!(ts(14), 1_709_201_472_500_000);
    assert_eq!(ts(15), 1_709_194_272_000_000);
    assert_eq!(b.column(16).as_binary::<i32>().value(0), [1, 2]);
    for c in b.columns() {
        assert!(c.is_null(1), "{:?}", c.data_type());
    }
}

/// A large result arrives in full batches, every record once.
#[tokio::test]
async fn reads_in_batches() {
    let n = BATCH_ROWS * 2 + 7;
    let out = read(&format!("SELECT g AS id FROM generate_series(1, {n}) g"))
        .await
        .expect("read");
    assert_eq!(out.len(), 3);
    assert_eq!(out[0].num_rows(), BATCH_ROWS);
    assert_eq!(rows(&out), n);
    let last = out[2].column(0).as_primitive::<Int64Type>();
    assert_eq!(last.value(last.len() - 1), n as i64);
}

/// A query with no rows sends nothing and succeeds.
#[tokio::test]
async fn empty_result_sends_nothing() {
    let out = read("SELECT 1 AS x WHERE false").await.expect("read");
    assert!(out.is_empty());
}

/// A bad query, an unreadable column type or a duplicate column name fails
/// the node at `sql`.
#[tokio::test]
async fn bad_queries_fail() {
    for (sql, want) in [
        ("SELEC 1", "The query failed."),
        (
            "SELECT interval '1 day' AS gap",
            "Column \"gap\" has the type interval",
        ),
        ("SELECT 1 AS a, 2 AS a", "Two columns are named \"a\""),
    ] {
        let d = read(sql).await.expect_err(sql);
        assert!(d.summary.starts_with(want), "{sql}: {}", d.summary);
        assert_eq!(d.location.path.expect("path").to_string(), "sql");
    }
}

/// A `numeric` too fine for a big_number fails the node naming the record.
#[tokio::test]
async fn too_fine_decimal_fails() {
    let d = read("SELECT 1.5::numeric AS a UNION ALL SELECT 0.123456789012::numeric")
        .await
        .expect_err("too fine");
    assert_eq!(d.summary, "Column \"a\" of record 2 could not be read.");
    assert!(d.detail.expect("detail").contains("round it in the query"));
}

/// Once nothing downstream listens the node stops reading and succeeds.
#[tokio::test]
async fn stops_when_downstream_leaves() {
    let node = build(testdb::config(&format!(
        "SELECT g FROM generate_series(1, {}) g",
        BATCH_ROWS * 4
    )))
    .expect("build");
    let (io, out) = io(None);
    drop(out);
    node.run(io).await.expect("stops quietly");
}
