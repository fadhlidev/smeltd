//! The MySQL, MariaDB and SQL Server servers the database node tests run
//! against (one reusable container each, shared by the test binary and
//! started on first use), and SQLite files made per test.
//!
//! Tests make their own tables under names no other test uses (`e2e_*`)
//! and drop them before they are made.

use std::sync::OnceLock;

use futures_util::TryStreamExt as _;
use serde_json::{Value, json};
use testcontainers::ReuseDirective;
use testcontainers_modules::mariadb::Mariadb;
use testcontainers_modules::mssql_server::MssqlServer;
use testcontainers_modules::mysql::Mysql;
use testcontainers_modules::testcontainers::runners::SyncRunner as _;
use testcontainers_modules::testcontainers::{Container, Image, ImageExt as _};

use crate::connections::{Database, Pool};

/// A running test server: where to reach it and the connection keys.
pub(crate) struct Server {
    /// The connection keys a node is given.
    pub connection: Value,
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
pub(crate) fn mysql() -> &'static Server {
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
pub(crate) fn mariadb() -> &'static Server {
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
pub(crate) fn sqlserver() -> &'static Server {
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
pub(crate) async fn setup(server: &Server, setup: &str) {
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
        Pool::Sqlite(p) => {
            sqlx::raw_sql(sqlx::AssertSqlSafe(setup.to_owned()))
                .execute(p)
                .await
                .expect("setup");
        }
        Pool::Postgres(_) => unreachable!("postgres has testdb"),
    }
    db.close().await;
}

/// The values of the first column of `sql`'s rows on `server`, as text
/// (`NULL` for nulls). Cast columns to text in the query.
pub(crate) async fn texts(server: &Server, sql: &str) -> Vec<String> {
    let conn = serde_json::from_value(server.connection.clone()).expect("connection");
    let db = Database::open(&conn).expect("open");
    let out: Vec<Option<String>> = match &db.pool {
        Pool::Mysql(p) => sqlx::query_scalar(sqlx::AssertSqlSafe(sql.to_owned()))
            .fetch_all(p)
            .await
            .expect(sql),
        Pool::Sqlite(p) => sqlx::query_scalar(sqlx::AssertSqlSafe(sql.to_owned()))
            .fetch_all(p)
            .await
            .expect(sql),
        Pool::Sqlserver(p) => {
            let mut c = p.get().await.expect("connect");
            let rows: Vec<tiberius::Row> = c
                .simple_query(sql)
                .await
                .expect(sql)
                .into_row_stream()
                .try_collect()
                .await
                .expect(sql);
            rows.iter()
                .map(|r| r.try_get::<&str, _>(0).expect(sql).map(str::to_owned))
                .collect()
        }
        Pool::Postgres(_) => unreachable!("postgres has testdb"),
    };
    db.close().await;
    out.into_iter()
        .map(|v| v.unwrap_or_else(|| "NULL".to_owned()))
        .collect()
}

/// A fresh SQLite file, deleted when dropped.
pub(crate) struct LiteFile {
    /// Folder of the file.
    dir: std::path::PathBuf,
    /// The file as a test server.
    pub server: Server,
}

impl LiteFile {
    /// Creates the file `name` in a folder of its own (named after `tag`
    /// and the process) and runs `setup` on it.
    pub(crate) async fn new(tag: &str, name: &str, setup: &str) -> Self {
        let dir = std::env::temp_dir().join(format!("smeltd-{tag}-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("dir");
        let path = dir.join("db.sqlite");
        let server = Server {
            connection: json!({ "name": "lite", "type": "sqlite", "database": path }),
        };
        if !setup.trim().is_empty() {
            self::setup(&server, setup).await;
        }
        Self { dir, server }
    }
}

impl Drop for LiteFile {
    /// Deletes the folder.
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}
