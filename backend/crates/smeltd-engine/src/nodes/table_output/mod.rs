//! `table_output`: writes the incoming records into a PostgreSQL table.
//!
//! ```yaml
//! - id: save
//!   type: table_output
//!   host: db.internal
//!   port: 5432                    # default 5432
//!   database: shop
//!   user: etl
//!   password: ${secret:SHOP_DB}   # never written in the file itself
//!   sslmode: require              # as for table_input
//!   schema: sales                 # optional; else the server's search path
//!   table: orders
//!   truncate: false               # empty the table first (default false)
//!   fields:                       # optional; default: every incoming field
//!     - name: total               # incoming field
//!       column: amount            # column it goes to (default: the name)
//! ```
//!
//! Records go to the table through one bulk copy in binary form, inside
//! one transaction for the whole run: either every record is in the table
//! when the run ends, or (on any failure) none is, and a `truncate` is
//! undone with it. Columns left out get their default.
//!
//! Values are converted to each column's type first, the same way
//! `select_values` converts them: text to numbers, dates and so on, and
//! numbers to narrower integer columns when they fit. A record with a value
//! that doesn't convert goes down the error link (code `bad_value`), or
//! fails the node when there is none. Rules of the table itself (unique
//! keys, `NOT NULL`, checks) are the database's to apply: a record breaking
//! one fails the run and nothing is written. A `numeric` column with fewer
//! digits after the point than a value rounds it, as the database always
//! does.
//!
//! Without `fields`, every incoming field goes to the column of the same
//! name, and every batch must carry the same fields as the first. The
//! records written are sent on unchanged, minus the rejected ones. The node
//! runs as one copy, so the run stays a single transaction.

#[cfg(test)]
mod fail_tests;
#[cfg(test)]
mod tests;
mod write;

use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::Diagnostic;

pub use super::postgres::fields::FieldColumn;
use super::postgres::fields::check_fields;
use super::postgres::{Login, Server, SslMode, TableRef, default_port};
use crate::pipeline::Node;
use crate::registry::NodeSpec;
use write::Writer;

/// Node type marker.
pub struct TableOutput;

/// Config of [`TableOutput`]. Its `Debug` hides the password.
#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct TableOutputConfig {
    /// Host name or address of the database server.
    pub host: String,
    /// Port the server listens on.
    #[serde(default = "default_port")]
    pub port: u16,
    /// Database to connect to.
    pub database: String,
    /// User to log in as.
    pub user: String,
    /// Password of `user`. Give it as `${secret:NAME}`, never as plain text.
    /// Leave out when the server needs none.
    #[serde(default)]
    pub password: Option<String>,
    /// Whether and how the connection is encrypted.
    #[serde(default)]
    pub sslmode: SslMode,
    /// Schema the table is in; the server's search path when left out.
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
    type Config = TableOutputConfig;
    const SINGLE_COPY: bool = true;

    /// Checks the config; the database is only reached when the node runs.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        Ok(Box::new(Writer::new(check(config)?)))
    }
}

/// The checked config.
pub(super) struct Checked {
    /// The server, logged in.
    server: Server,
    /// The table.
    table: TableRef,
    /// Empty the table first.
    truncate: bool,
    /// Fields and columns, when listed.
    fields: Option<Vec<FieldColumn>>,
}

/// Checks the login keys, the table name, and that listed fields and
/// columns are named and not repeated.
///
/// # Errors
/// The first problem, pointed at its key.
fn check(c: TableOutputConfig) -> Result<Checked, Diagnostic> {
    let server = Login {
        host: &c.host,
        port: c.port,
        database: &c.database,
        user: &c.user,
        password: c.password.as_deref(),
        sslmode: c.sslmode,
    }
    .check()?;
    let table = TableRef::check(c.schema.as_deref(), &c.table)?;
    if let Some(fields) = &c.fields {
        check_fields(fields, "fields", &[])?;
    }
    Ok(Checked {
        server,
        table,
        truncate: c.truncate,
        fields: c.fields,
    })
}
