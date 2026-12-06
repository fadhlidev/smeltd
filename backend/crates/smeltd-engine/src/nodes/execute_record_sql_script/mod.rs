//! `execute_record_sql_script`: executes a SQL statement or SQL file named by
//! an incoming text field once per input record, passing executed records on.
//!
//! ```yaml
//! - id: run_row_sql
//!   type: execute_record_sql_script
//!   connection: shop
//!   sql_field: stmt               # incoming text field holding SQL (or file path)
//!   read_from_file: false         # true: treat sql_field as a .sql file path
//!   transaction: true             # default true: commit at end, rollback on error
//! ```
//!
//! Supports PostgreSQL (via `connection` or inline login keys), MySQL/MariaDB,
//! and SQLite. Null or blank values in `sql_field` are routed to the error link
//! (`empty_sql`) or fail the node when no error link is attached.

mod exec;
#[cfg(test)]
mod tests;

use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use super::db_source::{LoginKeys, Source};
use super::postgres::SslMode;
use crate::connections::ConnectionRef;
use crate::pipeline::Node;
use crate::registry::{Category, NodeSpec};
use exec::Runner;

/// Node type marker.
pub struct ExecuteRecordSqlScript;

/// Config of [`ExecuteRecordSqlScript`]. Its `Debug` hides the password.
#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ExecuteRecordSqlScriptConfig {
    /// Target database connection (`connections/<name>.yaml`). Leave out to
    /// supply inline PostgreSQL login keys instead.
    #[serde(default)]
    pub connection: Option<ConnectionRef>,
    /// PostgreSQL host (without `connection`).
    #[serde(default)]
    pub host: Option<String>,
    /// PostgreSQL port; 5432 when omitted.
    #[serde(default)]
    pub port: Option<u16>,
    /// PostgreSQL database name (without `connection`).
    #[serde(default)]
    pub database: Option<String>,
    /// PostgreSQL username (without `connection`).
    #[serde(default)]
    pub user: Option<String>,
    /// PostgreSQL password (use `${secret:NAME}`).
    #[serde(default)]
    pub password: Option<String>,
    /// PostgreSQL SSL mode.
    #[serde(default)]
    pub sslmode: Option<SslMode>,
    /// Incoming text field carrying the SQL statement (or path to a `.sql` file).
    #[schemars(extend("x-smeltd-widget" = "field"))]
    pub sql_field: String,
    /// When `true`, `sql_field` is treated as a file path whose contents are
    /// read and executed as SQL (default `false`).
    #[serde(default)]
    pub read_from_file: bool,
    /// Optional remote storage profile when `read_from_file: true` reads remote paths.
    #[serde(default)]
    pub storage: Option<crate::vfs::StorageRef>,
    /// Wrap all executions in a single transaction (default `true`).
    #[serde(default = "yes")]
    pub transaction: bool,
}

/// Default `true`.
fn yes() -> bool {
    true
}

impl std::fmt::Debug for ExecuteRecordSqlScriptConfig {
    /// Prints every field except `password`.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ExecuteRecordSqlScriptConfig")
            .field("connection", &self.connection)
            .field("host", &self.host)
            .field("port", &self.port)
            .field("database", &self.database)
            .field("user", &self.user)
            .field("password", &self.password.as_ref().map(|_| "***"))
            .field("sslmode", &self.sslmode)
            .field("sql_field", &self.sql_field)
            .field("read_from_file", &self.read_from_file)
            .field("storage", &self.storage)
            .field("transaction", &self.transaction)
            .finish()
    }
}

impl NodeSpec for ExecuteRecordSqlScript {
    const TYPE: &'static str = "execute_record_sql_script";
    const CATEGORY: Category = Category::Scripting;
    const ICON: &'static str = "database-zap";
    const SINGLE_COPY: bool = true;
    type Config = ExecuteRecordSqlScriptConfig;
    const DESCRIPTION: &'static str =
        "Executes a SQL statement or SQL file from an incoming field for each record.";
    const EXAMPLE: &'static str = r#"- id: run_row_sql
  type: execute_record_sql_script
  connection: shop
  sql_field: stmt
  transaction: true
"#;

    /// Validates connection settings and `sql_field`.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        Ok(Box::new(Runner::new(check(config)?)))
    }
}

/// Validated configuration passed to [`Runner`].
pub(super) struct Checked {
    /// Database source.
    pub source: Source,
    /// Incoming text field carrying SQL or a file path.
    pub sql_field: String,
    /// Whether `sql_field` holds a file path.
    pub read_from_file: bool,
    /// Optional remote storage profile for SQL files.
    pub storage: Option<crate::vfs::StorageRef>,
    /// Whether to wrap execution in a transaction.
    pub transaction: bool,
}

/// Validates `config`.
///
/// # Errors
/// Missing/ambiguous database settings or blank `sql_field`.
fn check(config: ExecuteRecordSqlScriptConfig) -> Result<Checked, Diagnostic> {
    let source = Source::check(
        config.connection,
        LoginKeys {
            host: config.host.as_deref(),
            port: config.port,
            database: config.database.as_deref(),
            user: config.user.as_deref(),
            password: config.password.as_deref(),
            sslmode: config.sslmode,
        },
    )?;
    if config.sql_field.trim().is_empty() {
        return Err(Diagnostic::error("\"sql_field\" needs a field name.")
            .at_path(KeyPath::root().key("sql_field")));
    }
    Ok(Checked {
        source,
        sql_field: config.sql_field,
        read_from_file: config.read_from_file,
        storage: config.storage,
        transaction: config.transaction,
    })
}
