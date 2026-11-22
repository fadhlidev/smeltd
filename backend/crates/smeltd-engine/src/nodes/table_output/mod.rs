//! `table_output`: writes the incoming records into a database table:
//! PostgreSQL, MySQL, MariaDB, SQLite or SQL Server.
//!
//! ```yaml
//! - id: save
//!   type: table_output
//!   connection: shop              # connections/shop.yaml in the project
//!   schema: sales                 # optional; else the connection's own
//!   table: orders
//!   truncate: false               # empty the table first (default false)
//!   fields:                       # optional; default: every incoming field
//!     - name: total               # incoming field
//!       column: amount            # column it goes to (default: the name)
//! ```
//!
//! A PostgreSQL server can also be given by its login keys (`host`,
//! `port`, `database`, `user`, `password`, `sslmode`, as for
//! `table_input`) instead of a connection.
//!
//! Everything happens inside one transaction for the whole run: either
//! every record is in the table when the run ends, or (on any failure)
//! none is, and a `truncate` is undone with it. PostgreSQL receives the
//! records through one bulk copy in binary form; SQL Server through one
//! bulk load per batch when every value fits its column as is; the others
//! (and SQL Server otherwise) through insert statements of many rows each.
//! Columns left out get their default.
//!
//! Values are converted to each column's type first, the same way
//! `select_values` converts them: text to numbers, dates and so on, and
//! numbers to narrower integer columns when they fit. A record with a value
//! that doesn't convert goes down the error link (code `bad_value`), or
//! fails the node when there is none. Rules of the table itself (unique
//! keys, `NOT NULL`, checks, sizes) are the database's to apply: a record
//! breaking one fails the run and nothing is written. A decimal column with
//! fewer digits after the point than a value rounds it, as the database
//! does. SQLite columns declared without a type it names keep each value
//! as its field's type.
//!
//! Without `fields`, every incoming field goes to the column of the same
//! name, and every batch must carry the same fields as the first. The
//! records written are sent on unchanged, minus the rejected ones. The node
//! runs as one copy, so the run stays a single transaction.

#[cfg(test)]
mod connection_tests;
#[cfg(test)]
mod fail_tests;
#[cfg(test)]
mod server_tests;
mod sql;
#[cfg(test)]
mod tests;
mod write;

use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::Diagnostic;

use super::db_source::{LoginKeys, Source};
pub use super::postgres::SslMode;
use super::postgres::TableRef;
pub use super::postgres::fields::FieldColumn;
use super::postgres::fields::check_fields;
use crate::connections::ConnectionRef;
use crate::pipeline::Node;
use crate::registry::{Category, NodeSpec};
use write::Writer;

/// Node type marker.
pub struct TableOutput;

/// Config of [`TableOutput`]. Its `Debug` hides the password.
#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct TableOutputConfig {
    /// The database to write to: the name of a connection file in the
    /// project's `connections/` folder. Leave out to give the login keys of
    /// a PostgreSQL server instead.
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
    /// Leave out when the server needs none.
    #[serde(default)]
    pub password: Option<String>,
    /// Whether and how the connection is encrypted; `prefer` when left out.
    #[serde(default)]
    pub sslmode: Option<SslMode>,
    /// Schema the table is in; the connection's own when left out.
    #[serde(default)]
    pub schema: Option<String>,
    /// Table to write to. It must exist.
    pub table: String,
    /// Empty the table before writing (undone if the run fails).
    #[serde(default)]
    pub truncate: bool,
    /// Fields to write and the columns they go to; every incoming field to
    /// the column of its name when left out.
    #[serde(default)]
    pub fields: Option<Vec<FieldColumn>>,
}

impl std::fmt::Debug for TableOutputConfig {
    /// Shows every key but the password, which reads `***` when set.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TableOutputConfig")
            .field("connection", &self.connection)
            .field("host", &self.host)
            .field("port", &self.port)
            .field("database", &self.database)
            .field("user", &self.user)
            .field("password", &self.password.as_ref().map(|_| "***"))
            .field("sslmode", &self.sslmode)
            .field("schema", &self.schema)
            .field("table", &self.table)
            .field("truncate", &self.truncate)
            .field("fields", &self.fields)
            .finish()
    }
}

impl NodeSpec for TableOutput {
    const TYPE: &'static str = "table_output";
    const CATEGORY: Category = Category::Output;
    const ICON: &'static str = "table";
    type Config = TableOutputConfig;
    const DESCRIPTION: &'static str = "Writes the incoming records into a database table: PostgreSQL, MySQL, MariaDB, SQLite or SQL Server.";
    const EXAMPLE: &'static str = r#"- id: save
  type: table_output
  connection: shop              # connections/shop.yaml in the project
  schema: sales                 # optional; else the connection's own
  table: orders
  truncate: false               # empty the table first (default false)
  fields:                       # optional; default: every incoming field
    - name: total               # incoming field
      column: amount            # column it goes to (default: the name)
"#;
    const SINGLE_COPY: bool = true;

    /// Checks the config; the database is only reached when the node runs.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        Ok(Box::new(Writer::new(check(config)?)))
    }
}

/// The checked config.
pub(super) struct Checked {
    /// Where to connect.
    source: Source,
    /// Schema the table is in, as given.
    schema: Option<String>,
    /// Table name, as given.
    table_name: String,
    /// The table, quoted for PostgreSQL.
    table: TableRef,
    /// Empty the table first.
    truncate: bool,
    /// Fields and columns, when listed.
    fields: Option<Vec<FieldColumn>>,
}

/// Checks where to connect, the table name, and that listed fields and
/// columns are named and not repeated.
///
/// # Errors
/// The first problem, pointed at its key.
fn check(c: TableOutputConfig) -> Result<Checked, Diagnostic> {
    let login = LoginKeys {
        host: c.host.as_deref(),
        port: c.port,
        database: c.database.as_deref(),
        user: c.user.as_deref(),
        password: c.password.as_deref(),
        sslmode: c.sslmode,
    };
    let source = Source::check(c.connection, login)?;
    let table = TableRef::check(c.schema.as_deref(), &c.table)?;
    if let Some(fields) = &c.fields {
        check_fields(fields, "fields", &[])?;
    }
    Ok(Checked {
        source,
        schema: c.schema,
        table_name: c.table,
        table,
        truncate: c.truncate,
        fields: c.fields,
    })
}
