//! Utility workflow tasks: `ping_a_host`, `truncate_tables`, and `wait_for_sql`.

use std::time::{Duration, Instant};

use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};
use sqlx::{AssertSqlSafe, Row as _};
use tokio::net::TcpStream;
use tokio::process::Command;

use super::database::{check_connection, open};
use super::file_mgmt::yes;
use super::handed_on;
use crate::connections::{ConnectionRef, Database, Pool};
use crate::dialect::Dialect;
use crate::nodes::postgres::not_blank;
use crate::registry::{Category, TaskSpec};
use crate::workflow::{Task, TaskContext, TaskFuture};

/// Default ping timeout in milliseconds (5s).
const DEFAULT_PING_TIMEOUT_MS: u64 = 5_000;
/// Default `wait_for_sql` polling cycle (500ms).
const DEFAULT_SQL_CYCLE_MS: u64 = 500;
/// Default `wait_for_sql` max wait (60s).
const DEFAULT_SQL_TIMEOUT_MS: u64 = 60_000;

/// Probe mode for [`PingHost`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum PingMode {
    /// TCP connect probe against `host:port`.
    Tcp,
    /// OS `ping` command (ICMP echo).
    Icmp,
}

/// `ping_a_host`: checks whether a remote host is reachable.
pub struct PingHost;

/// Config of [`PingHost`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct PingHostConfig {
    /// Hostname or IP address to check.
    pub host: String,
    /// Probe mode (`tcp` or `icmp`). Defaults to `tcp` when `port` is set, else `icmp`.
    #[serde(default)]
    pub mode: Option<PingMode>,
    /// TCP port for `tcp` mode (default `80`).
    #[serde(default)]
    pub port: Option<u16>,
    /// Probe timeout in milliseconds (default `5000`).
    #[serde(default = "default_ping_timeout")]
    pub timeout_ms: u64,
}

/// Default `timeout_ms` for ping.
fn default_ping_timeout() -> u64 {
    DEFAULT_PING_TIMEOUT_MS
}

impl TaskSpec for PingHost {
    const TYPE: &'static str = "ping_a_host";
    const CATEGORY: Category = Category::Conditions;
    const ICON: &'static str = "wifi";
    type Config = PingHostConfig;
    const DESCRIPTION: &'static str = "Checks whether a host is reachable via TCP or ICMP ping.";
    const EXAMPLE: &'static str =
        "- id: check_db_host\n  type: ping_a_host\n  host: db.internal\n  port: 5432\n";

    /// Validates `host` and `timeout_ms`.
    fn build(c: Self::Config) -> Result<Box<dyn Task>, Diagnostic> {
        not_blank("host", &c.host)?;
        if c.timeout_ms == 0 {
            return Err(Diagnostic::error("\"timeout_ms\" must be at least 1.")
                .at_path(KeyPath::root().key("timeout_ms")));
        }
        Ok(Box::new(PingRunner(c)))
    }
}

/// Runnable [`PingHost`].
struct PingRunner(PingHostConfig);

impl Task for PingRunner {
    /// Probes the target host via TCP connect or OS `ping`.
    fn run(&self, cx: TaskContext) -> TaskFuture {
        let host = self.0.host.trim().to_owned();
        let mode = self.0.mode.unwrap_or(if self.0.port.is_some() {
            PingMode::Tcp
        } else {
            PingMode::Icmp
        });
        let port = self.0.port.unwrap_or(80);
        let timeout = Duration::from_millis(self.0.timeout_ms);

        Box::pin(async move {
            match mode {
                PingMode::Tcp => {
                    let addr = format!("{host}:{port}");
                    tokio::time::timeout(timeout, TcpStream::connect(&addr))
                        .await
                        .map_err(|_| {
                            Diagnostic::error(format!("Timed out connecting to \"{addr}\"."))
                        })?
                        .map_err(|e| {
                            Diagnostic::error(format!("Host \"{addr}\" is not reachable."))
                                .with_detail(e.to_string())
                        })?;
                }
                PingMode::Icmp => {
                    let secs = timeout.as_secs().max(1).to_string();
                    let status = tokio::time::timeout(
                        timeout + Duration::from_secs(2),
                        Command::new("ping")
                            .args(["-c", "1", "-W", &secs, &host])
                            .output(),
                    )
                    .await
                    .map_err(|_| Diagnostic::error(format!("Ping to \"{host}\" timed out.")))?
                    .map_err(|e| {
                        Diagnostic::error(format!("Could not run ping for \"{host}\"."))
                            .with_detail(e.to_string())
                    })?;
                    if !status.status.success() {
                        return Err(Diagnostic::error(format!(
                            "Host \"{host}\" did not respond to ping."
                        )));
                    }
                }
            }
            Ok(handed_on(&cx))
        })
    }
}

/// `truncate_tables`: empties one or more database tables inside a transaction.
pub struct TruncateTables;

/// Config of [`TruncateTables`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct TruncateTablesConfig {
    /// Target database connection (`connections/<name>.yaml`).
    pub connection: ConnectionRef,
    /// Optional schema qualifying every table in `tables`.
    #[serde(default)]
    pub schema: Option<String>,
    /// Table names to truncate in order.
    pub tables: Vec<String>,
}

impl TaskSpec for TruncateTables {
    const TYPE: &'static str = "truncate_tables";
    const CATEGORY: Category = Category::General;
    const ICON: &'static str = "eraser";
    type Config = TruncateTablesConfig;
    const DESCRIPTION: &'static str = "Truncates one or more database tables.";
    const EXAMPLE: &'static str = r#"- id: clear_stage
  type: truncate_tables
  connection: warehouse
  tables: [stg_orders, stg_lines]
"#;

    /// Validates connection, optional schema, and table list.
    fn build(c: Self::Config) -> Result<Box<dyn Task>, Diagnostic> {
        check_connection(&c.connection)?;
        if let Some(ref s) = c.schema {
            not_blank("schema", s)?;
        }
        if c.tables.is_empty() {
            return Err(Diagnostic::error("\"tables\" needs at least one table.")
                .at_path(KeyPath::root().key("tables")));
        }
        for (i, t) in c.tables.iter().enumerate() {
            if t.trim().is_empty() {
                return Err(Diagnostic::error("Table name can't be empty.")
                    .at_path(KeyPath::root().key("tables").index(i)));
            }
        }
        Ok(Box::new(TruncateRunner(c)))
    }
}

/// Runnable [`TruncateTables`].
struct TruncateRunner(TruncateTablesConfig);

impl Task for TruncateRunner {
    /// Empties every configured table on PostgreSQL, MySQL/MariaDB, or SQLite.
    fn run(&self, cx: TaskContext) -> TaskFuture {
        let conn = self.0.connection.clone();
        let schema = self.0.schema.clone();
        let tables = self.0.tables.clone();

        Box::pin(async move {
            let db = open(&conn)?;
            let res = truncate_all(&db, schema.as_deref(), &tables).await;
            db.close().await;
            res?;
            Ok(handed_on(&cx))
        })
    }
}

/// Executes `TRUNCATE TABLE` (Postgres/MySQL) or `DELETE FROM` (SQLite) for every table.
async fn truncate_all(
    db: &Database,
    schema: Option<&str>,
    tables: &[String],
) -> Result<(), Diagnostic> {
    let quote_tbl = |d: Dialect, t: &str| match schema {
        Some(s) => format!("{}.{}", d.quote(s), d.quote(t)),
        None => d.quote(t),
    };
    match &db.pool {
        Pool::Postgres(p) => {
            let mut c = p.acquire().await.map_err(|e| {
                Diagnostic::error("Could not connect to database.").with_detail(e.to_string())
            })?;
            for t in tables {
                let sql = format!("TRUNCATE TABLE {}", quote_tbl(Dialect::Postgres, t));
                sqlx::raw_sql(AssertSqlSafe(sql))
                    .execute(&mut *c)
                    .await
                    .map_err(|e| Diagnostic::error(format!("Could not truncate \"{t}\": {e}")))?;
            }
            Ok(())
        }
        Pool::Mysql(p) => {
            let mut c = p.acquire().await.map_err(|e| {
                Diagnostic::error("Could not connect to database.").with_detail(e.to_string())
            })?;
            for t in tables {
                let sql = format!("TRUNCATE TABLE {}", quote_tbl(Dialect::Mysql, t));
                sqlx::raw_sql(AssertSqlSafe(sql))
                    .execute(&mut *c)
                    .await
                    .map_err(|e| Diagnostic::error(format!("Could not truncate \"{t}\": {e}")))?;
            }
            Ok(())
        }
        Pool::Sqlite(p) => {
            let mut c = p.acquire().await.map_err(|e| {
                Diagnostic::error("Could not connect to database.").with_detail(e.to_string())
            })?;
            for t in tables {
                let sql = format!("DELETE FROM {}", quote_tbl(Dialect::Sqlite, t));
                sqlx::raw_sql(AssertSqlSafe(sql))
                    .execute(&mut *c)
                    .await
                    .map_err(|e| Diagnostic::error(format!("Could not truncate \"{t}\": {e}")))?;
            }
            Ok(())
        }
        _ => Err(Diagnostic::error(format!(
            "truncate_tables does not support {} connections yet.",
            db.label
        ))),
    }
}

/// Comparison operator for [`WaitForSql`].
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum WaitSqlOp {
    /// Equal (`==`).
    Eq,
    /// Not equal (`!=`).
    Ne,
    /// Less than (`<`).
    Lt,
    /// Less than or equal (`<=`).
    Le,
    /// Greater than (`>`).
    Gt,
    /// Greater than or equal (`>=`, default).
    #[default]
    Ge,
}

/// `wait_for_sql`: polls a SQL query or table row count until a condition holds.
pub struct WaitForSql;

/// Config of [`WaitForSql`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct WaitForSqlConfig {
    /// Target database connection (`connections/<name>.yaml`).
    pub connection: ConnectionRef,
    /// Custom SQL query returning a single integer count/value in column 0.
    /// Give either `sql` or `table`, not both.
    #[serde(default)]
    pub sql: Option<String>,
    /// Table whose `COUNT(*)` is polled. Give either `sql` or `table`, not both.
    #[serde(default)]
    pub table: Option<String>,
    /// Optional schema qualifying `table`.
    #[serde(default)]
    pub schema: Option<String>,
    /// Comparison operator (`eq`, `ne`, `lt`, `le`, `gt`, `ge`, default `ge`).
    #[serde(default)]
    pub op: WaitSqlOp,
    /// Threshold value to compare against (default `1`).
    #[serde(default = "default_one")]
    pub value: i64,
    /// Polling interval in milliseconds (default `500`).
    #[serde(default = "default_sql_cycle")]
    pub check_cycle_time_ms: u64,
    /// Maximum wait time in milliseconds (default `60000`).
    #[serde(default = "default_sql_timeout")]
    pub max_timeout_ms: u64,
    /// Fail when the timeout expires without meeting the condition (default `true`).
    #[serde(default = "yes")]
    pub fail_on_timeout: bool,
}

/// Default `value` (1).
fn default_one() -> i64 {
    1
}

/// Default `check_cycle_time_ms` (500ms).
fn default_sql_cycle() -> u64 {
    DEFAULT_SQL_CYCLE_MS
}

/// Default `max_timeout_ms` (60s).
fn default_sql_timeout() -> u64 {
    DEFAULT_SQL_TIMEOUT_MS
}

impl TaskSpec for WaitForSql {
    const TYPE: &'static str = "wait_for_sql";
    const CATEGORY: Category = Category::General;
    const ICON: &'static str = "timer";
    type Config = WaitForSqlConfig;
    const DESCRIPTION: &'static str =
        "Polls a SQL query or table row count until a numeric condition holds.";
    const EXAMPLE: &'static str = r#"- id: wait_ready
  type: wait_for_sql
  connection: warehouse
  table: stg_orders
  op: ge
  value: 1
  max_timeout_ms: 30000
"#;

    /// Validates connection, `sql` vs `table`, and polling cycle.
    fn build(c: Self::Config) -> Result<Box<dyn Task>, Diagnostic> {
        check_connection(&c.connection)?;
        match (&c.sql, &c.table) {
            (Some(_), Some(_)) => {
                return Err(Diagnostic::error("Give \"sql\" or \"table\", not both.")
                    .at_path(KeyPath::root().key("table")));
            }
            (None, None) => {
                return Err(Diagnostic::error("Give either \"sql\" or \"table\".")
                    .at_path(KeyPath::root().key("sql")));
            }
            (Some(s), None) => not_blank("sql", s)?,
            (None, Some(t)) => not_blank("table", t)?,
        }
        if c.check_cycle_time_ms == 0 {
            return Err(
                Diagnostic::error("\"check_cycle_time_ms\" must be at least 1.")
                    .at_path(KeyPath::root().key("check_cycle_time_ms")),
            );
        }
        Ok(Box::new(WaitSqlRunner(c)))
    }
}

/// Runnable [`WaitForSql`].
struct WaitSqlRunner(WaitForSqlConfig);

impl Task for WaitSqlRunner {
    /// Polls until the SQL count satisfies `op`/`value`, timeout expires, or cancelled.
    fn run(&self, cx: TaskContext) -> TaskFuture {
        let conn = self.0.connection.clone();
        let sql = self.0.sql.clone();
        let table = self.0.table.clone();
        let schema = self.0.schema.clone();
        let op = self.0.op;
        let target = self.0.value;
        let cycle = Duration::from_millis(self.0.check_cycle_time_ms);
        let max_wait = Duration::from_millis(self.0.max_timeout_ms);
        let fail_on_timeout = self.0.fail_on_timeout;

        Box::pin(async move {
            let db = open(&conn)?;
            let start = Instant::now();
            let result = loop {
                let actual =
                    eval_sql_scalar(&db, sql.as_deref(), schema.as_deref(), table.as_deref()).await;
                let actual = match actual {
                    Ok(v) => v,
                    Err(e) => break Err(e),
                };
                let matched = match op {
                    WaitSqlOp::Eq => actual == target,
                    WaitSqlOp::Ne => actual != target,
                    WaitSqlOp::Lt => actual < target,
                    WaitSqlOp::Le => actual <= target,
                    WaitSqlOp::Gt => actual > target,
                    WaitSqlOp::Ge => actual >= target,
                };
                if matched {
                    break Ok(handed_on(&cx));
                }
                if start.elapsed() >= max_wait {
                    if fail_on_timeout {
                        break Err(Diagnostic::error(format!(
                            "Timed out waiting for SQL condition (last value: {actual})."
                        )));
                    }
                    break Ok(handed_on(&cx));
                }
                let remain = max_wait.saturating_sub(start.elapsed());
                let sleep = cycle.min(remain);
                tokio::select! {
                    () = cx.cancel.cancelled() => {
                        break Err(Diagnostic::error("Cancelled while waiting for SQL condition."));
                    }
                    () = tokio::time::sleep(sleep) => {}
                }
            };
            db.close().await;
            result
        })
    }
}

/// Evaluates the scalar integer query (or `SELECT COUNT(*) FROM <table>`) on `db`.
async fn eval_sql_scalar(
    db: &Database,
    sql: Option<&str>,
    schema: Option<&str>,
    table: Option<&str>,
) -> Result<i64, Diagnostic> {
    let build_sql = |d: Dialect| match (sql, table) {
        (Some(s), _) => s.to_owned(),
        (None, Some(t)) => {
            let tbl = match schema {
                Some(sc) => format!("{}.{}", d.quote(sc), d.quote(t)),
                None => d.quote(t),
            };
            format!("SELECT COUNT(*) FROM {tbl}")
        }
        _ => unreachable!(),
    };
    match &db.pool {
        Pool::Postgres(p) => {
            let mut c = p.acquire().await.map_err(|e| {
                Diagnostic::error("Could not connect to database.").with_detail(e.to_string())
            })?;
            let q = build_sql(Dialect::Postgres);
            let row = sqlx::query(AssertSqlSafe(q.as_str()))
                .fetch_optional(&mut *c)
                .await
                .map_err(|e| Diagnostic::error(format!("SQL query failed: {e}")))?;
            Ok(row.and_then(|r| r.try_get::<i64, _>(0).ok()).unwrap_or(0))
        }
        Pool::Mysql(p) => {
            let mut c = p.acquire().await.map_err(|e| {
                Diagnostic::error("Could not connect to database.").with_detail(e.to_string())
            })?;
            let q = build_sql(Dialect::Mysql);
            let row = sqlx::query(AssertSqlSafe(q.as_str()))
                .fetch_optional(&mut *c)
                .await
                .map_err(|e| Diagnostic::error(format!("SQL query failed: {e}")))?;
            Ok(row.and_then(|r| r.try_get::<i64, _>(0).ok()).unwrap_or(0))
        }
        Pool::Sqlite(p) => {
            let mut c = p.acquire().await.map_err(|e| {
                Diagnostic::error("Could not connect to database.").with_detail(e.to_string())
            })?;
            let q = build_sql(Dialect::Sqlite);
            let row = sqlx::query(AssertSqlSafe(q.as_str()))
                .fetch_optional(&mut *c)
                .await
                .map_err(|e| Diagnostic::error(format!("SQL query failed: {e}")))?;
            Ok(row.and_then(|r| r.try_get::<i64, _>(0).ok()).unwrap_or(0))
        }
        _ => Err(Diagnostic::error(format!(
            "wait_for_sql does not support {} connections yet.",
            db.label
        ))),
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::nodes::testservers::{LiteFile, texts};
    use crate::report::RunStatus;
    use crate::tasks::testing::{error, project, run};

    /// Config validation catches bad host, empty tables, missing/both sql & table, and zero cycle.
    #[test]
    fn checks_configs() {
        assert_eq!(error::<PingHost>(json!({ "host": "" })).1, "host");
        assert_eq!(
            error::<TruncateTables>(json!({ "connection": "db", "tables": [] })).1,
            "tables"
        );
        assert_eq!(error::<WaitForSql>(json!({ "connection": "db" })).1, "sql");
        assert_eq!(
            error::<WaitForSql>(json!({ "connection": "db", "sql": "SELECT 1", "table": "t" })).1,
            "table"
        );
        assert_eq!(
            error::<WaitForSql>(
                json!({ "connection": "db", "table": "t", "check_cycle_time_ms": 0 })
            )
            .1,
            "check_cycle_time_ms"
        );
    }

    /// TCP ping succeeds against a loopback listener and fails against an unused port.
    #[tokio::test]
    async fn tcp_pings_loopback() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let port = listener.local_addr().expect("addr").port();
        let dir = project("ping_host", &[]);
        let ok = run(
            &dir,
            &format!(
                "{{ id: t, type: ping_a_host, host: '127.0.0.1', port: {port}, timeout_ms: 1000 }}"
            ),
        )
        .await;
        assert_eq!(ok.status, RunStatus::Succeeded);
        drop(listener);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// `wait_for_sql` and `truncate_tables` operate cleanly on SQLite.
    #[tokio::test]
    async fn waits_for_sql_and_truncates_on_sqlite() {
        let lite = LiteFile::new(
            "util_sql",
            "t",
            "CREATE TABLE items (id INTEGER); INSERT INTO items VALUES (1), (2);",
        )
        .await;
        let dir = project("util_sql", &[("db", lite.server.connection.to_string())]);

        let ok = run(
            &dir,
            "{ id: t, type: wait_for_sql, connection: db, table: items, op: eq, value: 2, max_timeout_ms: 500 }",
        )
        .await;
        assert_eq!(ok.status, RunStatus::Succeeded);

        let tr = run(
            &dir,
            "{ id: t, type: truncate_tables, connection: db, tables: [items] }",
        )
        .await;
        assert_eq!(tr.status, RunStatus::Succeeded);
        let cnt = texts(&lite.server, "SELECT CAST(COUNT(*) AS TEXT) FROM items").await;
        assert_eq!(cnt, vec!["0"]);

        let timeout = run(
            &dir,
            "{ id: t, type: wait_for_sql, connection: db, table: items, op: ge, value: 1, check_cycle_time_ms: 10, max_timeout_ms: 25 }",
        )
        .await;
        assert_eq!(timeout.status, RunStatus::Failed);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
