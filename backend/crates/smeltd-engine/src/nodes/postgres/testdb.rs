//! The PostgreSQL server the database node tests run against: one
//! container for the whole test binary, started on first use.
//!
//! The container is named and marked for reuse, so later test runs find it
//! running instead of starting another one; tests make their own tables
//! under names no other test uses.

use std::sync::OnceLock;

use serde_json::{Value, json};
use sqlx::postgres::{PgConnectOptions, PgConnection};
use sqlx::{AssertSqlSafe, ConnectOptions as _};
use testcontainers::ReuseDirective;
use testcontainers_modules::postgres::Postgres;
use testcontainers_modules::testcontainers::runners::SyncRunner as _;
use testcontainers_modules::testcontainers::{Container, ImageExt as _};

/// Throwaway login of the test server.
const USER: &str = "smeltd";
/// Password of [`USER`]; a test value, never a real one.
const PASSWORD: &str = "test-only-password";
/// Database the tests use.
const DATABASE: &str = "smeltd";

/// The running server and where to reach it.
struct Server {
    /// Kept so the container lives as long as the test binary.
    _container: Container<Postgres>,
    /// Host to connect to.
    host: String,
    /// Port mapped to the server's 5432.
    port: u16,
}

/// The shared server, started on first use.
static SERVER: OnceLock<Server> = OnceLock::new();

/// The shared server. Starts it the first time, on a thread of its own: the
/// blocking runner can't start inside the async test runtime.
///
/// # Panics
/// No container engine, or the container doesn't start.
fn server() -> &'static Server {
    SERVER.get_or_init(|| {
        std::thread::spawn(|| {
            let container = Postgres::default()
                .with_user(USER)
                .with_password(PASSWORD)
                .with_db_name(DATABASE)
                .with_name("docker.io/library/postgres")
                .with_tag("17-alpine")
                .with_container_name("smeltd-test-postgres")
                .with_reuse(ReuseDirective::Always)
                .start()
                .expect("start the PostgreSQL container (is DOCKER_HOST set?)");
            let host = container.get_host().expect("container host").to_string();
            let port = container.get_host_port_ipv4(5432).expect("container port");
            Server {
                _container: container,
                host,
                port,
            }
        })
        .join()
        .expect("container start-up thread")
    })
}

/// The login keys of a config for the test server.
pub(crate) fn login() -> Value {
    let s = server();
    json!({
        "host": s.host,
        "port": s.port,
        "database": DATABASE,
        "user": USER,
        "password": PASSWORD,
        "sslmode": "disable",
    })
}

/// A `table_input` config reading `sql` from the test server.
pub(crate) fn config(sql: &str) -> Value {
    let mut v = login();
    v["sql"] = json!(sql);
    v
}

/// Host and port of the test server.
pub(crate) fn address() -> (String, u16) {
    let s = server();
    (s.host.clone(), s.port)
}

/// The test password, for checks that it never shows.
pub(crate) const fn password() -> &'static str {
    PASSWORD
}

/// Runs the `sql` statements (separated by `;`) on the test server, to set
/// up the tables a test reads.
///
/// # Panics
/// A statement fails.
pub(crate) async fn seed(sql: &str) {
    let mut conn = connect().await;
    sqlx::raw_sql(AssertSqlSafe(sql.to_owned()))
        .execute(&mut conn)
        .await
        .expect("seed statements");
}

/// Creates (afresh) table `name` with the column definitions `cols`, and
/// runs `rows` (statements filling it) after.
///
/// # Panics
/// A statement fails.
pub(crate) async fn table(name: &str, cols: &str, rows: &str) {
    seed(&format!(
        "DROP TABLE IF EXISTS {name}; CREATE TABLE {name} ({cols}); {rows}"
    ))
    .await;
}

/// The login keys of the test server plus `table` and the keys of `extra`.
pub(crate) fn target(table: &str, extra: Value) -> Value {
    let mut v = login();
    v["table"] = json!(table);
    if let Value::Object(m) = extra {
        for (k, x) in m {
            v[k] = x;
        }
    }
    v
}

/// A connection to the test server.
///
/// # Panics
/// The server can't be reached.
async fn connect() -> PgConnection {
    let s = server();
    PgConnectOptions::new_without_pgpass()
        .host(&s.host)
        .port(s.port)
        .username(USER)
        .password(PASSWORD)
        .database(DATABASE)
        .connect()
        .await
        .expect("connect to the test server")
}

/// The rows `sql` returns, its one column read as text (null as `NULL`),
/// to check what a test wrote.
///
/// # Panics
/// The query fails.
pub(crate) async fn texts(sql: &str) -> Vec<String> {
    let mut conn = connect().await;
    sqlx::query_scalar::<_, Option<String>>(AssertSqlSafe(sql.to_owned()))
        .fetch_all(&mut conn)
        .await
        .expect("query")
        .into_iter()
        .map(|v| v.unwrap_or_else(|| "NULL".to_owned()))
        .collect()
}
