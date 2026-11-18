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
mod plan;
#[cfg(test)]
mod tests;
mod write;

use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use super::postgres::{Login, Server, SslMode, default_port, not_blank, quote};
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

/// One field written to one column.
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct FieldColumn {
    /// Incoming field.
    pub name: String,
    /// Column it goes to; the field's name when left out.
    #[serde(default)]
    pub column: Option<String>,
}

impl FieldColumn {
    /// The column the field goes to.
    fn column(&self) -> &str {
        self.column.as_deref().unwrap_or(&self.name)
    }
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
    /// The table as written in messages (`sales.orders`).
    table_name: String,
    /// The table quoted for statements (`"sales"."orders"`).
    table_sql: String,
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
    not_blank("table", &c.table)?;
    if let Some(s) = &c.schema {
        not_blank("schema", s)?;
    }
    if let Some(fields) = &c.fields {
        check_fields(fields)?;
    }
    let (table_name, table_sql) = match &c.schema {
        Some(s) => (
            format!("{s}.{}", c.table),
            format!("{}.{}", quote(s), quote(&c.table)),
        ),
        None => (c.table.clone(), quote(&c.table)),
    };
    Ok(Checked {
        server,
        table_name,
        table_sql,
        truncate: c.truncate,
        fields: c.fields,
    })
}

/// Checks a `fields` list: not empty, every name and column set, no
/// column written twice.
///
/// # Errors
/// The first problem, pointed at it.
fn check_fields(fields: &[FieldColumn]) -> Result<(), Diagnostic> {
    let at = |i: usize, key: &str| KeyPath::root().key("fields").index(i).key(key);
    if fields.is_empty() {
        return Err(Diagnostic::error(
            "\"fields\" lists no field. Leave it out to write every field.",
        )
        .at_path(KeyPath::root().key("fields")));
    }
    for (i, f) in fields.iter().enumerate() {
        if f.name.trim().is_empty() {
            return Err(Diagnostic::error("The field name can't be empty.").at_path(at(i, "name")));
        }
        if f.column().trim().is_empty() {
            return Err(
                Diagnostic::error("The column name can't be empty.").at_path(at(i, "column"))
            );
        }
        if fields[..i].iter().any(|g| g.column() == f.column()) {
            return Err(
                Diagnostic::error(format!("Column \"{}\" is written twice.", f.column()))
                    .at_path(at(i, "column")),
            );
        }
    }
    Ok(())
}
