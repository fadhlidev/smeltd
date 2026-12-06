//! `dynamic_sql_record`: executes a SQL query read from an incoming string
//! field for each record and joins the returned rows onto the record.
//!
//! ```yaml
//! - id: lookup_dynamic
//!   type: dynamic_sql_record
//!   connection: shop              # connections/shop.yaml, any database
//!   sql_field: query_sql          # incoming string field holding the SQL
//!   template_sql: SELECT name FROM customers WHERE 1 = 0   # optional
//!   outer: false                  # keep record with nulls when 0 rows match
//!   limit: 1                      # optional: max rows per record
//!   prefix: "res_"                # optional: prefix on returned columns
//! ```
//!
//! On PostgreSQL the login keys (`host`, `port`, `database`, `user`,
//! `password`, `sslmode`) can stand in for `connection`; never both.
//!
//! Every record's query must return the same column names and types (taken
//! from `template_sql` when set, or from the first query that runs). A null
//! or blank `sql_field` keeps the record with null query columns when
//! `outer: true` (and the result columns are known), or rejects the record
//! (`bad_value`) otherwise. A query error rejects the record (`db_error`),
//! or fails the node when there is no error link.

mod exec;
#[cfg(test)]
mod tests;

use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use super::db_source::{LoginKeys, Source};
use super::postgres::{SslMode, not_blank};
use crate::connections::ConnectionRef;
use crate::pipeline::Node;
use crate::registry::{Category, NodeSpec};
use exec::Runner;

/// Node type marker.
pub struct DynamicSqlRecord;

/// Config of [`DynamicSqlRecord`]. Its `Debug` hides the password.
#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct DynamicSqlRecordConfig {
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
    /// Incoming text field containing the SQL query to run for each record.
    #[schemars(extend("x-smeltd-widget" = "field"))]
    pub sql_field: String,
    /// Optional template query used to determine output columns up front.
    #[serde(default)]
    #[schemars(extend("x-smeltd-widget" = "sql"))]
    pub template_sql: Option<String>,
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

impl std::fmt::Debug for DynamicSqlRecordConfig {
    /// Shows every key but the password, which reads `***` when set.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DynamicSqlRecordConfig")
            .field("connection", &self.connection)
            .field("host", &self.host)
            .field("port", &self.port)
            .field("database", &self.database)
            .field("user", &self.user)
            .field("password", &self.password.as_ref().map(|_| "***"))
            .field("sslmode", &self.sslmode)
            .field("sql_field", &self.sql_field)
            .field("template_sql", &self.template_sql)
            .field("outer", &self.outer)
            .field("limit", &self.limit)
            .field("prefix", &self.prefix)
            .finish()
    }
}

impl NodeSpec for DynamicSqlRecord {
    const TYPE: &'static str = "dynamic_sql_record";
    const CATEGORY: Category = Category::Lookup;
    const ICON: &'static str = "file-code-2";
    type Config = DynamicSqlRecordConfig;
    const DESCRIPTION: &'static str = "Executes a SQL query read from an incoming string field for each record and joins the returned rows onto the record.";
    const EXAMPLE: &'static str = r#"- id: lookup_dynamic
  type: dynamic_sql_record
  connection: shop              # connections/shop.yaml, any database
  sql_field: query_sql          # incoming string field holding the SQL
  template_sql: SELECT name FROM customers WHERE 1 = 0
  outer: false                  # keep record with nulls when 0 rows match
  limit: 1                      # optional: max rows per record
  prefix: "res_"                # optional: prefix on returned columns
"#;

    /// Checks the config; the database is only reached when the node runs.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        Ok(Box::new(Runner::new(check(config)?)))
    }
}

/// Checked config of [`DynamicSqlRecord`].
pub(super) struct Checked {
    /// Where to connect.
    pub(super) source: Source,
    /// Incoming text field carrying the SQL.
    pub(super) sql_field: String,
    /// Optional template query establishing result columns up front.
    pub(super) template_sql: Option<String>,
    /// Emit incoming record with nulls when 0 rows match.
    pub(super) outer: bool,
    /// Max matched rows per incoming record.
    pub(super) limit: Option<usize>,
    /// Optional prefix for returned column names.
    pub(super) prefix: Option<String>,
}

/// Checks connection/login keys, `sql_field`, `template_sql`, `limit`, and `prefix`.
///
/// # Errors
/// The first problem, pointed at its key.
fn check(c: DynamicSqlRecordConfig) -> Result<Checked, Diagnostic> {
    let login = LoginKeys {
        host: c.host.as_deref(),
        port: c.port,
        database: c.database.as_deref(),
        user: c.user.as_deref(),
        password: c.password.as_deref(),
        sslmode: c.sslmode,
    };
    let source = Source::check(c.connection, login)?;
    not_blank("sql_field", &c.sql_field)?;
    if let Some(t) = &c.template_sql {
        not_blank("template_sql", t)?;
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
        sql_field: c.sql_field,
        template_sql: c.template_sql,
        outer: c.outer,
        limit: c.limit,
        prefix: c.prefix,
    })
}
