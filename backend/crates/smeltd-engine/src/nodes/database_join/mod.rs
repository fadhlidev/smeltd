//! `database_join`: executes a parameterised SQL query for each incoming
//! record and joins the returned rows onto the record.
//!
//! ```yaml
//! - id: order_items
//!   type: database_join
//!   connection: shop              # connections/shop.yaml, any database
//!   sql: SELECT sku, qty FROM order_items WHERE order_id = $1
//!   params:                       # incoming fields bound in order
//!     - name: id
//!   outer: false                  # keep record with null query columns when 0 rows match
//!   limit: 10                     # optional: max matched rows per incoming record
//!   prefix: "item_"               # optional: prefix on returned query columns
//! ```
//!
//! On PostgreSQL the login keys (`host`, `port`, `database`, `user`,
//! `password`, `sslmode`) can stand in for `connection`; never both.
//!
//! Parameters use the database's own placeholders (`$1`, `$2` on PostgreSQL;
//! `?` on MySQL, MariaDB and SQLite). On PostgreSQL parameter values are
//! converted to the prepared statement's types; a value that doesn't convert
//! sends the record down the error link (`bad_value`). A query failure on a
//! record sends it down the error link (`db_error`), or fails the node when
//! there is no error link.

mod exec;
pub(crate) mod join;
#[cfg(test)]
mod tests;

use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use super::db_source::{LoginKeys, Source};
use super::execute_sql_script::Param;
use super::postgres::{SslMode, not_blank};
use crate::connections::ConnectionRef;
use crate::pipeline::Node;
use crate::registry::{Category, NodeSpec};
use exec::Joiner;

/// Node type marker.
pub struct DatabaseJoin;

/// Config of [`DatabaseJoin`]. Its `Debug` hides the password.
#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct DatabaseJoinConfig {
    /// The database to query: the name of a connection file in the project's
    /// `connections/` folder. Leave out to give PostgreSQL login keys instead.
    #[serde(default)]
    pub connection: Option<ConnectionRef>,
    /// Host name or address of the PostgreSQL server (without `connection`).
    #[serde(default)]
    pub host: Option<String>,
    /// Port the server listens on; 5432 when left out.
    #[serde(default)]
    pub port: Option<u16>,
    /// Database to connect to (without `connection`).
    #[serde(default)]
    pub database: Option<String>,
    /// User to log in as (without `connection`).
    #[serde(default)]
    pub user: Option<String>,
    /// Password of `user`. Give it as `${secret:NAME}`, never as plain text.
    #[serde(default)]
    pub password: Option<String>,
    /// Whether and how the connection is encrypted; `prefer` when left out.
    #[serde(default)]
    pub sslmode: Option<SslMode>,
    /// Parameterised query run once per incoming record.
    #[schemars(extend("x-smeltd-widget" = "sql"))]
    pub sql: String,
    /// Incoming fields bound to the query parameters in order.
    #[serde(default)]
    pub params: Vec<Param>,
    /// When true, records whose query returns no rows are still emitted with
    /// null values in the query columns.
    #[serde(default)]
    pub outer: bool,
    /// Maximum number of query rows joined per incoming record (omit for all).
    #[serde(default)]
    pub limit: Option<usize>,
    /// Optional prefix put in front of every returned query column name.
    #[serde(default)]
    pub prefix: Option<String>,
}

impl std::fmt::Debug for DatabaseJoinConfig {
    /// Shows every key but the password, which reads `***` when set.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DatabaseJoinConfig")
            .field("connection", &self.connection)
            .field("host", &self.host)
            .field("port", &self.port)
            .field("database", &self.database)
            .field("user", &self.user)
            .field("password", &self.password.as_ref().map(|_| "***"))
            .field("sslmode", &self.sslmode)
            .field("sql", &self.sql)
            .field("params", &self.params)
            .field("outer", &self.outer)
            .field("limit", &self.limit)
            .field("prefix", &self.prefix)
            .finish()
    }
}

impl NodeSpec for DatabaseJoin {
    const TYPE: &'static str = "database_join";
    const CATEGORY: Category = Category::Lookup;
    const ICON: &'static str = "database-search";
    type Config = DatabaseJoinConfig;
    const DESCRIPTION: &'static str = "Executes a parameterised SQL query for each incoming record and joins the returned rows onto the record.";
    const EXAMPLE: &'static str = r#"- id: order_items
  type: database_join
  connection: shop              # connections/shop.yaml, any database
  sql: SELECT sku, qty FROM order_items WHERE order_id = $1
  params:                       # incoming fields bound in order
    - name: id
  outer: false                  # keep record with nulls when 0 rows match
  limit: 10                     # optional: max rows per incoming record
  prefix: "item_"               # optional: prefix on returned columns
"#;

    /// Checks the config; the database is only reached when the node runs.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        Ok(Box::new(Joiner::new(check(config)?)))
    }
}

/// Checked config of [`DatabaseJoin`].
pub(super) struct Checked {
    /// Where to connect.
    pub(super) source: Source,
    /// Query to run per record.
    pub(super) sql: String,
    /// Incoming fields bound to parameters in order.
    pub(super) params: Vec<Param>,
    /// Emit incoming record with nulls when 0 rows match.
    pub(super) outer: bool,
    /// Max matched rows per incoming record.
    pub(super) limit: Option<usize>,
    /// Optional prefix for returned column names.
    pub(super) prefix: Option<String>,
}

/// Checks the connection or login keys, SQL, params, limit, and prefix.
///
/// # Errors
/// The first problem, pointed at its key.
fn check(c: DatabaseJoinConfig) -> Result<Checked, Diagnostic> {
    let login = LoginKeys {
        host: c.host.as_deref(),
        port: c.port,
        database: c.database.as_deref(),
        user: c.user.as_deref(),
        password: c.password.as_deref(),
        sslmode: c.sslmode,
    };
    let source = Source::check(c.connection, login)?;
    not_blank("sql", &c.sql)?;
    for (i, p) in c.params.iter().enumerate() {
        if p.name.trim().is_empty() {
            return Err(Diagnostic::error("The field name can't be empty.")
                .at_path(KeyPath::root().key("params").index(i).key("name")));
        }
    }
    if c.limit == Some(0) {
        return Err(Diagnostic::error(
            "\"limit\" must be at least 1, or leave it out for no limit.",
        )
        .at_path(KeyPath::root().key("limit")));
    }
    if let Some(p) = &c.prefix
        && p.is_empty()
    {
        return Err(
            Diagnostic::error("\"prefix\" can't be empty; leave it out for no prefix.")
                .at_path(KeyPath::root().key("prefix")),
        );
    }
    Ok(Checked {
        source,
        sql: c.sql,
        params: c.params,
        outer: c.outer,
        limit: c.limit,
        prefix: c.prefix,
    })
}
