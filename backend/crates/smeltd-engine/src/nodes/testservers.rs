//! The MySQL, MariaDB, SQL Server, ClickHouse and Snowflake (fakesnow)
//! servers the database node tests run against, the Mailpit server the mail tests send through and the RustFS
//! (S3-compatible) and SFTP servers the remote file tests use (one
//! reusable container each, shared by the test binary and started on first
//! use), and SQLite files made per test.
//!
//! Tests make their own tables under names no other test uses (`e2e_*`)
//! and drop them before they are made.
//!
//! When `SMELTD_TEST_<SERVER>` holds `host:port`, the tests use the server
//! there instead of starting a container (CI starts them all from
//! `compose.test.yaml`, see `make test-db`). It must take the same logins.

use std::sync::OnceLock;

use futures_util::TryStreamExt as _;
use serde_json::{Value, json};
use testcontainers::core::{IntoContainerPort as _, WaitFor};
use testcontainers::{GenericImage, ReuseDirective};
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

/// Where `SMELTD_TEST_<server>` says an already running test server
/// listens, when it is set.
///
/// # Panics
/// The value isn't `host:port`.
pub(crate) fn external(server: &str) -> Option<(String, u16)> {
    let var = format!("SMELTD_TEST_{server}");
    std::env::var(&var)
        .ok()
        .map(|v| parse_address(&v).unwrap_or_else(|| panic!("{var} must be host:port, got {v:?}")))
}

/// `host:port` split in two; `None` when it isn't that shape.
fn parse_address(v: &str) -> Option<(String, u16)> {
    let (host, port) = v.trim().rsplit_once(':')?;
    let port = port.parse().ok()?;
    (!host.is_empty()).then(|| (host.to_owned(), port))
}

/// Waits on a thread of its own until something accepts TCP connections
/// on `host:port`, for servers started outside the tests that may still be
/// coming up.
///
/// # Panics
/// Nothing listens within [`READY_WITHIN`].
pub(crate) fn wait_listening(host: &str, port: u16) {
    let started = std::time::Instant::now();
    while std::net::TcpStream::connect((host, port)).is_err() {
        assert!(
            started.elapsed() < READY_WITHIN,
            "nothing listens on {host}:{port}"
        );
        std::thread::sleep(std::time::Duration::from_secs(1));
    }
}

/// [`start`], unless `SMELTD_TEST_<server>` points at a running server.
fn start_or_use<I: Image + Send + 'static>(
    server: &str,
    image: impl FnOnce() -> testcontainers::ContainerRequest<I> + Send + 'static,
    port: u16,
) -> (String, u16) {
    external(server).unwrap_or_else(|| start(image, port))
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

/// How long a server may take to answer after its container starts.
const READY_WITHIN: std::time::Duration = std::time::Duration::from_secs(180);

/// Waits on a thread of its own until `server` answers `SELECT 1`. A
/// reused container that was stopped (the system's low-memory killer stops
/// them under heavy builds) is started again by testcontainers without
/// waiting for it to be ready; tests would then fail to connect.
///
/// # Panics
/// The server doesn't answer within [`READY_WITHIN`].
fn wait_ready(server: Server) -> Server {
    std::thread::spawn(move || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");
        let started = std::time::Instant::now();
        let mut last = String::new();
        while started.elapsed() < READY_WITHIN {
            match rt.block_on(ping(&server)) {
                Ok(()) => return server,
                Err(e) => last = e,
            }
            std::thread::sleep(std::time::Duration::from_secs(1));
        }
        panic!("the test server did not get ready: {last}");
    })
    .join()
    .expect("readiness thread")
}

/// Runs `SELECT 1` on `server` through a fresh pool.
///
/// # Errors
/// The connection or the query failed; the message says why.
async fn ping(server: &Server) -> Result<(), String> {
    let conn = serde_json::from_value(server.connection.clone()).expect("connection");
    let db = Database::open(&conn).map_err(|d| d.summary)?;
    let done = match &db.pool {
        Pool::Mysql(p) => sqlx::raw_sql("SELECT 1")
            .execute(p)
            .await
            .map(drop)
            .map_err(|e| e.to_string()),
        Pool::Sqlserver(p) => match p.get().await {
            Ok(mut c) => match c.simple_query("SELECT 1").await {
                Ok(s) => s.into_results().await.map(drop).map_err(|e| e.to_string()),
                Err(e) => Err(e.to_string()),
            },
            Err(e) => Err(e.to_string()),
        },
        Pool::Clickhouse(c) => crate::connections::clickhouse::execute(c, "SELECT 1")
            .await
            .map(drop)
            .map_err(|e| e.to_string()),
        Pool::Bigquery(c) => crate::connections::bigquery::execute(c, "SELECT 1")
            .await
            .map(drop)
            .map_err(|e| e.to_string()),
        Pool::Snowflake(c) => crate::connections::snowflake::execute(c, "SELECT 1")
            .await
            .map(drop)
            .map_err(|e| e.to_string()),
        Pool::Sqlite(_) | Pool::Postgres(_) => Ok(()),
    };
    db.close().await;
    done
}

/// The MySQL 8.4 server (user `root`, no password, database `test`).
pub(crate) fn mysql() -> &'static Server {
    static S: OnceLock<Server> = OnceLock::new();
    S.get_or_init(|| {
        let (host, port) = start_or_use(
            "MYSQL",
            || {
                Mysql::default()
                    .with_name("docker.io/library/mysql")
                    .with_tag("8.4")
                    .with_container_name("smeltd-test-mysql")
            },
            3306,
        );
        wait_ready(Server {
            connection: json!({ "name": "my", "type": "mysql", "host": host, "port": port,
                "database": "test", "user": "root", "sslmode": "disable" }),
        })
    })
}

/// The MariaDB 11.4 server (user `root`, no password, database `test`).
pub(crate) fn mariadb() -> &'static Server {
    static S: OnceLock<Server> = OnceLock::new();
    S.get_or_init(|| {
        let (host, port) = start_or_use(
            "MARIADB",
            || {
                Mariadb::default()
                    .with_name("docker.io/library/mariadb")
                    .with_tag("11.4")
                    .with_container_name("smeltd-test-mariadb")
            },
            3306,
        );
        wait_ready(Server {
            connection: json!({ "name": "maria", "type": "mariadb", "host": host, "port": port,
                "database": "test", "user": "root", "sslmode": "disable" }),
        })
    })
}

/// The SQL Server 2022 server, logged in as `sa` with the image's public
/// test password.
pub(crate) fn sqlserver() -> &'static Server {
    static S: OnceLock<Server> = OnceLock::new();
    S.get_or_init(|| {
        let (host, port) = start_or_use(
            "MSSQL",
            || {
                MssqlServer::default()
                    .with_accept_eula()
                    .with_tag("2022-latest")
                    .with_container_name("smeltd-test-mssql")
            },
            1433,
        );
        wait_ready(Server {
            connection: json!({ "name": "ms", "type": "sqlserver", "host": host, "port": port,
                "database": "master", "user": "sa",
                "password": MssqlServer::DEFAULT_SA_PASSWORD, "sslmode": "require" }),
        })
    })
}

/// Login of the ClickHouse test server (test values only): user,
/// password and database.
pub(crate) const CLICKHOUSE_LOGIN: (&str, &str, &str) = ("smeltd", "test-only-password", "test");

/// The ClickHouse 25.8 server, its HTTP port, logged in as
/// [`CLICKHOUSE_LOGIN`].
pub(crate) fn clickhouse() -> &'static Server {
    static S: OnceLock<Server> = OnceLock::new();
    S.get_or_init(|| {
        let (user, password, database) = CLICKHOUSE_LOGIN;
        let (host, port) = start_or_use(
            "CLICKHOUSE",
            move || {
                GenericImage::new("docker.io/clickhouse/clickhouse-server", "25.8")
                    .with_exposed_port(8123.tcp())
                    .with_wait_for(WaitFor::Nothing)
                    .with_env_var("CLICKHOUSE_USER", user)
                    .with_env_var("CLICKHOUSE_PASSWORD", password)
                    .with_env_var("CLICKHOUSE_DB", database)
                    .with_container_name("smeltd-test-clickhouse")
            },
            8123,
        );
        wait_ready(Server {
            connection: json!({ "name": "ch", "type": "clickhouse", "host": host, "port": port,
                "database": database, "user": user, "password": password,
                "sslmode": "disable" }),
        })
    })
}

/// The fakesnow 0.13.2 server (Snowflake's SQL API over DuckDB) on plain
/// HTTP. Any non-empty token signs in; database `SMELTD`, schema `PUBLIC`.
pub(crate) fn snowflake() -> &'static Server {
    static S: OnceLock<Server> = OnceLock::new();
    S.get_or_init(|| {
        let (host, port) = start_or_use(
            "SNOWFLAKE",
            || {
                GenericImage::new("ghcr.io/tekumara/fakesnow", "0.13.2")
                    .with_exposed_port(64616.tcp())
                    .with_wait_for(WaitFor::Nothing)
                    .with_cmd(["fakesnow", "-s", "--host", "0.0.0.0", "--port", "64616"])
                    .with_container_name("smeltd-test-snowflake")
            },
            64616,
        );
        wait_ready(Server {
            connection: json!({ "name": "sf", "type": "snowflake", "host": host, "port": port,
                "database": "SMELTD", "user": "smeltd", "password": "test-only-token",
                "sslmode": "disable", "options": { "schema": "PUBLIC" } }),
        })
    })
}

/// A turn on the BigQuery test server: held for a whole test so BigQuery
/// tests run one at a time. The emulator serves one request at a time
/// and drops a request whose body it hasn't read within 15 s, so a
/// request queued behind another test's long write fails with an i/o
/// timeout.
pub(crate) async fn bigquery_turn() -> tokio::sync::MutexGuard<'static, ()> {
    static TURN: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
    TURN.lock().await
}

/// The BigQuery test server (the BigQuery emulator, project `smeltd`,
/// dataset `test`), reached without TLS and with any token.
/// `SMELTD_TEST_BIGQUERY` (`host:port`) points at a running one instead.
pub(crate) fn bigquery() -> &'static Server {
    static S: OnceLock<Server> = OnceLock::new();
    S.get_or_init(|| {
        let (host, port) = start_or_use(
            "BIGQUERY",
            || {
                GenericImage::new("ghcr.io/goccy/bigquery-emulator", "0.8.1")
                    .with_exposed_port(9050.tcp())
                    .with_wait_for(WaitFor::Nothing)
                    .with_cmd(["--project=smeltd", "--dataset=test"])
                    .with_container_name("smeltd-test-bigquery")
            },
            9050,
        );
        wait_ready(Server {
            connection: json!({ "name": "bq", "type": "bigquery", "host": host, "port": port,
                "database": "smeltd", "password": "test-only-token",
                "sslmode": "disable", "options": { "dataset": "test" } }),
        })
    })
}

/// The Mailpit test server: SMTP and API ports on the host. Any login is
/// accepted, without TLS. `SMELTD_TEST_MAILPIT_SMTP` and
/// `SMELTD_TEST_MAILPIT_API` (`host:port`, both set) point at a running one
/// instead.
pub(crate) fn mailpit() -> &'static (String, u16, u16) {
    static S: OnceLock<(String, u16, u16)> = OnceLock::new();
    S.get_or_init(|| {
        if let (Some((host, smtp)), Some((_, api))) =
            (external("MAILPIT_SMTP"), external("MAILPIT_API"))
        {
            wait_listening(&host, smtp);
            wait_listening(&host, api);
            return (host, smtp, api);
        }
        std::thread::spawn(|| {
            let c = GenericImage::new("docker.io/axllent/mailpit", "v1.29")
                .with_exposed_port(1025.tcp())
                .with_exposed_port(8025.tcp())
                .with_wait_for(WaitFor::message_on_stdout("accessible via"))
                .with_env_var("MP_SMTP_AUTH_ACCEPT_ANY", "1")
                .with_env_var("MP_SMTP_AUTH_ALLOW_INSECURE", "1")
                .with_container_name("smeltd-test-mailpit")
                .with_reuse(ReuseDirective::Always)
                .start()
                .expect("start the test container (is DOCKER_HOST set?)");
            let host = c.get_host().expect("host").to_string();
            let smtp = c.get_host_port_ipv4(1025).expect("smtp port");
            let api = c.get_host_port_ipv4(8025).expect("api port");
            // Reused: leave it running for the next test run.
            std::mem::forget(c);
            // A stopped reused container is started again without waiting
            // for its log line.
            wait_listening(&host, smtp);
            wait_listening(&host, api);
            (host, smtp, api)
        })
        .join()
        .expect("container start-up thread")
    })
}

/// Login of the SFTP test server (test values only): user, password, and
/// the folder in its home the user may write to.
pub(crate) const SFTP_LOGIN: (&str, &str, &str) = ("smeltd", "test-only-secret", "upload");

/// The SFTP test server: its address on the host. Its host key is
/// `testdata/sftp_host_key` and the user [`SFTP_LOGIN`] also logs in with
/// `testdata/sftp_user_key`. `SMELTD_TEST_SFTP` (`host:port`) points at a
/// running one instead, set up the same way.
pub(crate) fn sftp() -> &'static (String, u16) {
    static S: OnceLock<(String, u16)> = OnceLock::new();
    S.get_or_init(|| {
        if let Some((host, port)) = external("SFTP") {
            wait_listening(&host, port);
            return (host, port);
        }
        std::thread::spawn(|| {
            use testcontainers::CopyTargetOptions;
            let (user, password, dir) = SFTP_LOGIN;
            let c = GenericImage::new("docker.io/atmoz/sftp", "alpine")
                .with_exposed_port(22.tcp())
                .with_wait_for(WaitFor::message_on_stderr("Server listening"))
                .with_cmd([format!("{user}:{password}:1001:100:{dir}")])
                .with_copy_to(
                    CopyTargetOptions::new("/etc/ssh/ssh_host_ed25519_key").with_mode(0o600),
                    include_bytes!("../vfs/testdata/sftp_host_key").to_vec(),
                )
                .with_copy_to(
                    CopyTargetOptions::new("/etc/ssh/ssh_host_ed25519_key.pub").with_mode(0o644),
                    include_bytes!("../vfs/testdata/sftp_host_key.pub").to_vec(),
                )
                .with_copy_to(
                    CopyTargetOptions::new(format!("/home/{user}/.ssh/keys/smeltd.pub"))
                        .with_mode(0o644),
                    include_bytes!("../vfs/testdata/sftp_user_key.pub").to_vec(),
                )
                .with_container_name("smeltd-test-sftp")
                .with_reuse(ReuseDirective::Always)
                .start()
                .expect("start the test container (is DOCKER_HOST set?)");
            let host = c.get_host().expect("host").to_string();
            let port = c.get_host_port_ipv4(22).expect("ssh port");
            // Reused: leave it running for the next test run.
            std::mem::forget(c);
            wait_listening(&host, port);
            (host, port)
        })
        .join()
        .expect("container start-up thread")
    })
}

/// Login of the RustFS test server (test values only).
pub(crate) const RUSTFS_LOGIN: (&str, &str) = ("smeltd", "test-only-secret");

/// The RustFS (S3-compatible) test server: its address on the host, with
/// bucket `smeltd` made. `SMELTD_TEST_RUSTFS` (`host:port`) points at a
/// running one instead, which must take [`RUSTFS_LOGIN`] and hold that
/// bucket.
pub(crate) fn rustfs() -> &'static (String, u16) {
    static S: OnceLock<(String, u16)> = OnceLock::new();
    S.get_or_init(|| {
        if let Some((host, port)) = external("RUSTFS") {
            wait_listening(&host, port);
            return (host, port);
        }
        std::thread::spawn(|| {
            let c = GenericImage::new("docker.io/rustfs/rustfs", "1.0.3")
                .with_exposed_port(9000.tcp())
                .with_wait_for(WaitFor::message_on_stdout("RustFS Http API:"))
                .with_entrypoint("sh")
                .with_cmd(["-c", "mkdir -p /data/smeltd && exec /entrypoint.sh /data"])
                .with_env_var("RUSTFS_ACCESS_KEY", RUSTFS_LOGIN.0)
                .with_env_var("RUSTFS_SECRET_KEY", RUSTFS_LOGIN.1)
                .with_container_name("smeltd-test-rustfs")
                .with_reuse(ReuseDirective::Always)
                .start()
                .expect("start the test container (is DOCKER_HOST set?)");
            let host = c.get_host().expect("host").to_string();
            let port = c.get_host_port_ipv4(9000).expect("s3 port");
            // Reused: leave it running for the next test run.
            std::mem::forget(c);
            wait_listening(&host, port);
            (host, port)
        })
        .join()
        .expect("container start-up thread")
    })
}

/// The Kafka-compatible (Redpanda) test broker: `(host, port)`.
/// `SMELTD_TEST_KAFKA` (`host:port`) points at a running one instead.
pub(crate) fn kafka() -> &'static (String, u16) {
    static S: OnceLock<(String, u16)> = OnceLock::new();
    S.get_or_init(|| {
        if let Some((host, port)) = external("KAFKA") {
            wait_listening(&host, port);
            return (host, port);
        }
        std::thread::spawn(|| {
            let c = GenericImage::new("docker.io/redpandadata/redpanda", "v24.3.6")
                .with_wait_for(WaitFor::message_on_stderr("Successfully started Redpanda"))
                .with_mapped_port(19092, 19092.tcp())
                .with_cmd([
                    "redpanda",
                    "start",
                    "--smp",
                    "1",
                    "--memory",
                    "512M",
                    "--overprovisioned",
                    "--kafka-addr",
                    "0.0.0.0:19092",
                    "--advertise-kafka-addr",
                    "127.0.0.1:19092",
                ])
                .with_container_name("smeltd-test-kafka")
                .with_reuse(ReuseDirective::Always)
                .start()
                .expect("start the Kafka test container (is DOCKER_HOST set?)");
            std::mem::forget(c);
            wait_listening("127.0.0.1", 19092);
            ("127.0.0.1".to_owned(), 19092)
        })
        .join()
        .expect("container start-up thread")
    })
}

/// Login of the FTP test server (test values only): user and password.
pub(crate) const FTP_LOGIN: (&str, &str) = ("smeltd", "test-only-secret");

/// The FTP test server (passive mode on 127.0.0.1): `(host, port)`.
/// `SMELTD_TEST_FTP` (`host:port`) points at a running one instead.
pub(crate) fn ftp() -> &'static (String, u16) {
    static S: OnceLock<(String, u16)> = OnceLock::new();
    S.get_or_init(|| {
        if let Some((host, port)) = external("FTP") {
            wait_listening(&host, port);
            return (host, port);
        }
        std::thread::spawn(|| {
            let (user, password) = FTP_LOGIN;
            let mut img = GenericImage::new("docker.io/delfer/alpine-ftp-server", "latest")
                .with_wait_for(WaitFor::Nothing)
                .with_mapped_port(2121, 21.tcp())
                .with_env_var("USERS", format!("{user}|{password}"))
                .with_env_var("ADDRESS", "127.0.0.1")
                .with_env_var("MIN_PORT", "21210")
                .with_env_var("MAX_PORT", "21214")
                .with_container_name("smeltd-test-ftp")
                .with_reuse(ReuseDirective::Always);
            for p in 21210u16..=21214 {
                img = img.with_mapped_port(p, p.tcp());
            }
            let c = img
                .start()
                .expect("start the FTP test container (is DOCKER_HOST set?)");
            std::mem::forget(c);
            wait_listening("127.0.0.1", 2121);
            ("127.0.0.1".to_owned(), 2121)
        })
        .join()
        .expect("container start-up thread")
    })
}

/// Mailpit with both SMTP (1025) and POP3 (1110) enabled: `(host, smtp_port, pop3_port)`.
/// `SMELTD_TEST_MAILPIT_POP3_SMTP` + `SMELTD_TEST_MAILPIT_POP3` point at a running one instead.
pub(crate) fn mailpit_pop3() -> &'static (String, u16, u16) {
    static S: OnceLock<(String, u16, u16)> = OnceLock::new();
    S.get_or_init(|| {
        if let (Some((host, smtp)), Some((_, pop3))) =
            (external("MAILPIT_POP3_SMTP"), external("MAILPIT_POP3"))
        {
            wait_listening(&host, smtp);
            wait_listening(&host, pop3);
            return (host, smtp, pop3);
        }
        std::thread::spawn(|| {
            let c = GenericImage::new("docker.io/axllent/mailpit", "v1.29")
                .with_exposed_port(1025.tcp())
                .with_exposed_port(1110.tcp())
                .with_wait_for(WaitFor::message_on_stdout("accessible via"))
                .with_env_var("MP_SMTP_AUTH_ACCEPT_ANY", "1")
                .with_env_var("MP_SMTP_AUTH_ALLOW_INSECURE", "1")
                .with_env_var("MP_POP3_AUTH", "smeltd:test-only-password")
                .with_env_var("MP_POP3_BIND_ADDR", "0.0.0.0:1110")
                .with_container_name("smeltd-test-mailpit-pop3")
                .with_reuse(ReuseDirective::Always)
                .start()
                .expect("start the Mailpit POP3 test container (is DOCKER_HOST set?)");
            let host = c.get_host().expect("host").to_string();
            let smtp = c.get_host_port_ipv4(1025).expect("smtp port");
            let pop3 = c.get_host_port_ipv4(1110).expect("pop3 port");
            std::mem::forget(c);
            wait_listening(&host, smtp);
            wait_listening(&host, pop3);
            (host, smtp, pop3)
        })
        .join()
        .expect("container start-up thread")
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
        Pool::Clickhouse(c) => {
            for stmt in setup.split(';').filter(|s| !s.trim().is_empty()) {
                crate::connections::clickhouse::execute(c, stmt)
                    .await
                    .expect(stmt);
            }
        }
        Pool::Snowflake(c) => {
            for stmt in setup.split(';').filter(|s| !s.trim().is_empty()) {
                crate::connections::snowflake::execute(c, stmt)
                    .await
                    .expect(stmt);
            }
        }
        Pool::Bigquery(c) => {
            for stmt in setup.split(';').filter(|s| !s.trim().is_empty()) {
                crate::connections::bigquery::execute(c, stmt)
                    .await
                    .expect(stmt);
            }
        }
        Pool::Postgres(_) => unreachable!("postgres has testdb"),
    }
    db.close().await;
}

/// The tables of the BigQuery test server's dataset whose names start
/// with one of `prefixes`, listed through the API, as the test server has
/// no `INFORMATION_SCHEMA`.
pub(crate) async fn bigquery_tables(prefixes: &[&str]) -> Vec<String> {
    let conn = serde_json::from_value(bigquery().connection.clone()).expect("connection");
    let db = Database::open(&conn).expect("open");
    let Pool::Bigquery(c) = &db.pool else {
        unreachable!("bigquery connection")
    };
    let names = c.tables(None).await.expect("tables");
    db.close().await;
    names
        .into_iter()
        .filter(|n| prefixes.iter().any(|p| n.starts_with(p)))
        .collect()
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
        Pool::Clickhouse(c) => crate::connections::clickhouse::text_rows(c, sql, &[], 1)
            .await
            .expect(sql)
            .into_iter()
            .map(|mut r| {
                // Nulls read as empty text: write `ifNull(x, 'NULL')`.
                Some(r.swap_remove(0))
            })
            .collect(),
        Pool::Snowflake(c) => {
            let mut rows = c.run(sql, &[]).await.expect(sql);
            assert_eq!(rows.partitions, 1, "{sql}: more rows than a test reads");
            std::mem::take(&mut rows.first)
                .into_iter()
                .map(|mut r| r.swap_remove(0))
                .collect()
        }
        Pool::Bigquery(c) => {
            let mut rows = c.run(sql, &[]).await.expect(sql);
            std::mem::take(&mut rows.page)
                .into_iter()
                .map(|r| {
                    r.first()
                        .filter(|v| !v.is_null())
                        .map(crate::connections::bigquery::text)
                })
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

/// `SMELTD_TEST_*` addresses: `host:port` or nothing.
#[test]
fn addresses_parse_as_host_and_port() {
    assert_eq!(
        parse_address("127.0.0.1:55432"),
        Some(("127.0.0.1".to_owned(), 55432))
    );
    assert_eq!(parse_address(" db:1 "), Some(("db".to_owned(), 1)));
    for bad in ["", "db", ":5432", "db:", "db:x", "db:70000"] {
        assert_eq!(parse_address(bad), None, "{bad}");
    }
}
