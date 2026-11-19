//! Tests of `table_input` against real MySQL, MariaDB and SQL Server
//! servers: one reusable container each, shared by the test binary and
//! started on first use. Tables are named `e2e_ti_*`, unused by any other
//! test, and dropped before they are made.

use std::sync::OnceLock;

use arrow_array::cast::AsArray as _;
use arrow_array::types::{
    Date32Type, Decimal128Type, Float64Type, Int64Type, TimestampMicrosecondType,
};
use arrow_array::{Array as _, RecordBatch};
use serde_json::{Value, json};
use smeltd_core::ValueType;
use testcontainers::ReuseDirective;
use testcontainers_modules::mariadb::Mariadb;
use testcontainers_modules::mssql_server::MssqlServer;
use testcontainers_modules::mysql::Mysql;
use testcontainers_modules::testcontainers::runners::SyncRunner as _;
use testcontainers_modules::testcontainers::{Container, Image, ImageExt as _};

use super::*;
use crate::connections::{Database, Pool};
use crate::nodes::testing::{collect, config};
use crate::types::value_type;

/// A running test server: where to reach it and the connection keys.
struct Server {
    /// The connection given to `table_input`.
    connection: Value,
}

/// Starts `image` as the reusable container `name` on a thread of its own
/// (the blocking runner can't start inside the async test runtime) and
/// returns the host and the port mapped to `port`.
///
/// # Panics
/// No container engine, or the container doesn't start.
fn start<I: Image + Send + 'static>(
    image: impl FnOnce() -> testcontainers::ContainerRequest<I> + Send + 'static,
    port: u16,
) -> (String, u16) {
    std::thread::spawn(move || {
        let c: Container<I> = image()
            .with_reuse(ReuseDirective::Always)
            .start()
            .expect("start the test container (is DOCKER_HOST set?)");
        let host = c.get_host().expect("container host").to_string();
        let p = c.get_host_port_ipv4(port).expect("container port");
        // Reused containers outlive the test binary; dropping the handle
        // leaves it running for the next run.
        std::mem::forget(c);
        (host, p)
    })
    .join()
    .expect("container start-up thread")
}

/// The MySQL 8.4 server (user `root`, no password, database `test`).
fn mysql() -> &'static Server {
    static S: OnceLock<Server> = OnceLock::new();
    S.get_or_init(|| {
        let (host, port) = start(
            || {
                Mysql::default()
                    .with_name("docker.io/library/mysql")
                    .with_tag("8.4")
                    .with_container_name("smeltd-test-mysql")
            },
            3306,
        );
        Server {
            connection: json!({ "name": "my", "type": "mysql", "host": host, "port": port,
                "database": "test", "user": "root", "sslmode": "disable" }),
        }
    })
}

/// The MariaDB 11.4 server (user `root`, no password, database `test`).
fn mariadb() -> &'static Server {
    static S: OnceLock<Server> = OnceLock::new();
    S.get_or_init(|| {
        let (host, port) = start(
            || {
                Mariadb::default()
                    .with_name("docker.io/library/mariadb")
                    .with_tag("11.4")
                    .with_container_name("smeltd-test-mariadb")
            },
            3306,
        );
        Server {
            connection: json!({ "name": "maria", "type": "mariadb", "host": host, "port": port,
                "database": "test", "user": "root", "sslmode": "disable" }),
        }
    })
}

/// The SQL Server 2022 server, logged in as `sa` with the image's public
/// test password.
fn sqlserver() -> &'static Server {
    static S: OnceLock<Server> = OnceLock::new();
    S.get_or_init(|| {
        let (host, port) = start(
            || {
                MssqlServer::default()
                    .with_accept_eula()
                    .with_tag("2022-latest")
                    .with_container_name("smeltd-test-mssql")
            },
            1433,
        );
        Server {
            connection: json!({ "name": "ms", "type": "sqlserver", "host": host, "port": port,
                "database": "master", "user": "sa",
                "password": MssqlServer::DEFAULT_SA_PASSWORD, "sslmode": "require" }),
        }
    })
}

/// Runs the `;`-separated statements of `setup` on `server`.
async fn setup(server: &Server, setup: &str) {
    let conn = serde_json::from_value(server.connection.clone()).expect("connection");
    let db = Database::open(&conn).expect("open");
    match &db.pool {
        Pool::Mysql(p) => {
            for stmt in setup.split(';').filter(|s| !s.trim().is_empty()) {
                sqlx::raw_sql(sqlx::AssertSqlSafe(stmt.to_owned()))
                    .execute(p)
                    .await
                    .expect(stmt);
            }
        }
        Pool::Sqlserver(p) => {
            let mut c = p.get().await.expect("connect");
            for stmt in setup.split(';').filter(|s| !s.trim().is_empty()) {
                let s = c.simple_query(stmt).await.expect(stmt);
                let _: Vec<_> = s.into_results().await.expect(stmt);
            }
        }
        _ => unreachable!("mysql or sql server"),
    }
    db.close().await;
}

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

/// `connection test` and `schema` work on every server.
#[tokio::test]
async fn probes_every_server() {
    setup(
        mysql(),
        "DROP TABLE IF EXISTS e2e_ti_probe; CREATE TABLE e2e_ti_probe (d DECIMAL(10,2))",
    )
    .await;
    for server in [mysql(), mariadb(), sqlserver()] {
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
