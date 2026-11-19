//! Tests of `table_input` with a `connection`: config checks, and reading
//! a real SQLite database file of every type.

use arrow_array::cast::AsArray as _;
use arrow_array::types::{Date32Type, Float64Type, Int64Type, TimestampMicrosecondType};
use arrow_array::{Array as _, RecordBatch};
use serde_json::{Value, json};
use smeltd_core::{Diagnostic, ValueType};
use sqlx::sqlite::SqliteConnectOptions;
use sqlx::{ConnectOptions as _, Connection as _, Executor as _};

use super::*;
use crate::nodes::testing::{collect, config, io};
use crate::pipeline::BATCH_ROWS;
use crate::types::value_type;

/// A fresh SQLite file holding `setup`, deleted when dropped.
struct LiteFile {
    /// Folder of the file.
    dir: std::path::PathBuf,
    /// The file.
    path: std::path::PathBuf,
}

impl LiteFile {
    /// Creates the file `name` in a folder of its own and runs `setup` on it.
    async fn new(name: &str, setup: &'static str) -> Self {
        let dir = std::env::temp_dir().join(format!("smeltd-ti-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("dir");
        let path = dir.join("db.sqlite");
        let mut conn = SqliteConnectOptions::new()
            .filename(&path)
            .create_if_missing(true)
            .connect()
            .await
            .expect("connect");
        conn.execute(setup).await.expect("setup");
        conn.close().await.expect("close");
        Self { dir, path }
    }

    /// A `table_input` config reading `sql` from the file.
    fn config(&self, sql: &str) -> Value {
        json!({
            "connection": { "name": "lite", "type": "sqlite", "database": self.path },
            "sql": sql,
        })
    }

    /// Reads `sql` from the file.
    async fn read(&self, sql: &str) -> Result<Vec<RecordBatch>, Diagnostic> {
        collect(build(self.config(sql)).expect("build"), Vec::new()).await
    }
}

impl Drop for LiteFile {
    /// Deletes the folder.
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

/// Builds from JSON.
fn build(v: Value) -> Result<Box<dyn Node>, Diagnostic> {
    TableInput::build(config(v))
}

/// The error a build fails with.
fn build_err(v: Value) -> Diagnostic {
    build(v).err().expect("build error")
}

/// Login keys can't come with a connection; without one they are needed.
#[test]
fn connection_or_login() {
    for key in ["host", "port", "database", "user", "password", "sslmode"] {
        let mut v = json!({ "connection": "shop", "sql": "SELECT 1" });
        v[key] = if key == "port" {
            json!(1)
        } else {
            json!("prefer")
        };
        let d = build_err(v);
        assert!(
            d.summary.contains("with \"connection\""),
            "{key}: {}",
            d.summary
        );
        assert_eq!(d.location.path.expect("path").to_string(), key);
    }
    let d = build_err(json!({ "host": "db", "user": "u", "sql": "SELECT 1" }));
    assert!(
        d.summary.starts_with("\"database\" is missing."),
        "{}",
        d.summary
    );
    assert_eq!(d.location.path.expect("path").to_string(), "database");
    let d = build_err(json!({ "sql": "SELECT 1" }));
    assert!(d.summary.contains("Give \"connection\""), "{}", d.summary);
}

/// A connection with a problem fails the build at its key.
#[test]
fn checks_the_connection() {
    let d = build_err(json!({
        "connection": { "name": "shop", "type": "postgres", "database": "d" },
        "sql": "SELECT 1",
    }));
    assert!(
        d.summary.starts_with("connection \"shop\": "),
        "{}",
        d.summary
    );
    assert_eq!(
        d.location.path.expect("path").to_string(),
        "connection.host"
    );
}

/// A connection only named builds, but can't run outside a project.
#[tokio::test]
async fn named_connection_needs_a_run() {
    let node = build(json!({ "connection": "shop", "sql": "SELECT 1" })).expect("build");
    let d = collect(node, Vec::new()).await.expect_err("not read");
    assert!(
        d.summary.contains("connection \"shop\" wasn't read"),
        "{}",
        d.summary
    );
}

/// The config's `Debug` shows the connection but not its password.
#[test]
fn debug_hides_connection_password() {
    let c: TableInputConfig = serde_json::from_value(json!({
        "connection": { "type": "mysql", "host": "h", "database": "d", "password": "pw-19ab" },
        "sql": "SELECT 1",
    }))
    .expect("config");
    let text = format!("{c:?}");
    assert!(!text.contains("pw-19ab"), "{text}");
    assert!(text.contains("Mysql"), "{text}");
}

/// Every SQLite type arrives as its smeltd type; untyped columns take the
/// type of their first value; nulls stay null.
#[tokio::test]
async fn reads_every_sqlite_type() {
    let db = LiteFile::new(
        "types",
        "CREATE TABLE t (i INTEGER, r REAL, b BOOLEAN, s TEXT, d DATE, ts DATETIME,
                         tm TIME, bl BLOB, n NUMERIC);
         INSERT INTO t VALUES (7, 1.5, 1, 'x', '2024-02-29', '2024-02-29 10:11:12.5',
                               '10:11', x'0102', 3);
         INSERT INTO t VALUES (NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL);",
    )
    .await;
    let out = db
        .read("SELECT *, i * 2 AS e, 'a' || s AS c, NULL AS z FROM t ORDER BY i IS NULL")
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
            T::Number,
            T::Boolean,
            T::String,
            T::Date,
            T::Timestamp,
            T::String,
            T::Binary,
            T::Integer,
            T::Integer,
            T::String,
            T::String
        ]
    );
    assert_eq!(b.column(0).as_primitive::<Int64Type>().value(0), 7);
    assert_eq!(b.column(1).as_primitive::<Float64Type>().value(0), 1.5);
    assert!(b.column(2).as_boolean().value(0));
    assert_eq!(b.column(3).as_string::<i32>().value(0), "x");
    assert_eq!(b.column(4).as_primitive::<Date32Type>().value(0), 19_782);
    assert_eq!(
        b.column(5)
            .as_primitive::<TimestampMicrosecondType>()
            .value(0),
        1_709_201_472_500_000
    );
    assert_eq!(b.column(6).as_string::<i32>().value(0), "10:11");
    assert_eq!(b.column(7).as_binary::<i32>().value(0), [1, 2]);
    assert_eq!(b.column(8).as_primitive::<Int64Type>().value(0), 3);
    assert_eq!(b.column(9).as_primitive::<Int64Type>().value(0), 14);
    assert_eq!(b.column(10).as_string::<i32>().value(0), "ax");
    for c in b.columns() {
        assert!(c.is_null(1), "{:?}", c.data_type());
    }
}

/// Numbers in a text column become text; text in an integer column fails
/// naming the record.
#[tokio::test]
async fn sqlite_values_must_fit_their_column() {
    let db = LiteFile::new(
        "fit",
        "CREATE TABLE t (i INTEGER, s TEXT);
         INSERT INTO t VALUES (1, 2), (2, 2.5), (3, 'x');
         CREATE TABLE u (i INTEGER);
         INSERT INTO u VALUES (1), ('one');",
    )
    .await;
    let out = db.read("SELECT s FROM t ORDER BY i").await.expect("read");
    let s = out[0].column(0).as_string::<i32>();
    assert_eq!((s.value(0), s.value(1), s.value(2)), ("2", "2.5", "x"));
    let d = db
        .read("SELECT i FROM u ORDER BY rowid")
        .await
        .expect_err("text");
    assert_eq!(d.summary, "Column \"i\" of record 2 could not be read.");
    assert!(
        d.detail
            .expect("detail")
            .contains("can't be read as integer")
    );
}

/// A large result comes in full batches; an empty one sends nothing; a
/// bad query fails at `sql`; leaving downstream stops the read.
#[tokio::test]
async fn reads_sqlite_in_batches() {
    let db = LiteFile::new("batches", "CREATE TABLE t (i INTEGER);").await;
    let n = BATCH_ROWS * 2 + 3;
    let sql = format!(
        "WITH RECURSIVE g(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM g WHERE i < {n}) SELECT i FROM g"
    );
    let out = db.read(&sql).await.expect("read");
    assert_eq!(out.len(), 3);
    assert_eq!(out.iter().map(RecordBatch::num_rows).sum::<usize>(), n);
    assert!(db.read("SELECT i FROM t").await.expect("empty").is_empty());
    let d = db.read("SELEC 1").await.expect_err("bad");
    assert_eq!(d.summary, "The query failed.");
    assert_eq!(d.location.path.expect("path").to_string(), "sql");
    let (io, out) = io(None);
    drop(out);
    build(db.config(&sql))
        .expect("build")
        .run(io)
        .await
        .expect("stops quietly");
}

/// A database that can't be opened fails the run naming the connection.
#[tokio::test]
async fn missing_server_fails() {
    let v = json!({
        "connection": { "name": "shop", "type": "mysql", "host": "127.0.0.1", "port": 1,
                        "database": "d", "user": "u", "password": "pw-19cd",
                        "pool": { "acquire_timeout": 2 } },
        "sql": "SELECT 1",
    });
    let d = collect(build(v).expect("build"), Vec::new())
        .await
        .expect_err("no server");
    assert!(d.summary.contains("connection \"shop\""), "{}", d.summary);
    assert!(!format!("{d:?}").contains("pw-19cd"));
}
