//! `database_lookup`: adds to each record the values of the table row its
//! key fields match, in a database table.
//!
//! ```yaml
//! - id: customer
//!   type: database_lookup
//!   connection: shop              # connections/shop.yaml, any database
//!   schema: sales                 # optional; else the server's search path
//!   table: customers
//!   keys:                         # field = column, every one must match
//!     - name: customer_id
//!       column: id                # default: the name
//!   values:                       # columns added to the record
//!     - column: name
//!       name: customer_name       # default: the column
//!     - column: segment
//!   missing: keep                 # no row: keep (values null, default),
//!                                 # drop, or reject (error link)
//!   multiple: first               # several rows: first (default) or fail
//! ```
//!
//! On PostgreSQL the login keys (`host`, `port`, `database`, `user`,
//! `password`, `sslmode`) can stand in for `connection`; never both.
//!
//! Records are looked up a batch at a time: the keys of a batch go to a
//! temporary table (one binary bulk copy on PostgreSQL, a bulk load on
//! SQL Server when the keys fit, insert statements elsewhere) and come back matched in one query, so a lookup costs a few
//! round trips per batch, not one per record. Key values
//! are converted to the key column's type first, as `table_output` does; a
//! value that doesn't convert sends the record down the error link
//! (`bad_value`). An empty (null) key matches no row. With `missing:
//! reject`, a record no row matches goes down the error link as
//! `not_found`. When several rows match, `first` takes the one with the
//! lowest values (in `values` order); `fail` fails the node.
//!
//! The added fields are typed from the column types as `table_input` types
//! them, whatever values come back. Each copy of the node holds its own
//! connection; elsewhere than PostgreSQL in a transaction that changes
//! nothing but its key table.

mod bind;
#[cfg(test)]
mod connection_tests;
mod lookup;
mod sql;
#[cfg(test)]
mod tests;

use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use super::db_source::{LoginKeys, Source};
use super::postgres::fields::{FieldColumn, check_fields};
use super::postgres::{SslMode, TableRef};
use crate::connections::ConnectionRef;
use crate::pipeline::Node;
use crate::registry::{Category, NodeSpec};
use lookup::Lookup;

/// Node type marker.
pub struct DatabaseLookup;

/// One column added to the records.
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ValueColumn {
    /// Column of the table.
    pub column: String,
    /// Name of the added field; the column's when left out.
    #[serde(default)]
    pub name: Option<String>,
}

impl ValueColumn {
    /// The name of the added field.
    fn name(&self) -> &str {
        self.name.as_deref().unwrap_or(&self.column)
    }
}

/// What happens to a record no row matches.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum Missing {
    /// Send it on with the added fields null.
    #[default]
    Keep,
    /// Leave it out.
    Drop,
    /// Send it down the error link (`not_found`).
    Reject,
}

/// What happens when several rows match a record.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum Multiple {
    /// Take the row with the lowest values, in `values` order.
    #[default]
    First,
    /// Fail the node.
    Fail,
}

/// Config of [`DatabaseLookup`]. Its `Debug` hides the password.
#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct DatabaseLookupConfig {
    /// The database to look in: the name of a connection file in the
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
    /// Schema the table is in; the server's search path when left out.
    #[serde(default)]
    pub schema: Option<String>,
    /// Table to look in.
    pub table: String,
    /// Fields whose values must equal the columns of a row.
    pub keys: Vec<FieldColumn>,
    /// Columns of the matched row added to the record.
    pub values: Vec<ValueColumn>,
    /// What happens to a record no row matches.
    #[serde(default)]
    pub missing: Missing,
    /// What happens when several rows match a record.
    #[serde(default)]
    pub multiple: Multiple,
}

impl std::fmt::Debug for DatabaseLookupConfig {
    /// Shows every key but the password, which reads `***` when set.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DatabaseLookupConfig")
            .field("connection", &self.connection)
            .field("host", &self.host)
            .field("port", &self.port)
            .field("database", &self.database)
            .field("user", &self.user)
            .field("password", &self.password.as_ref().map(|_| "***"))
            .field("sslmode", &self.sslmode)
            .field("schema", &self.schema)
            .field("table", &self.table)
            .field("keys", &self.keys)
            .field("values", &self.values)
            .field("missing", &self.missing)
            .field("multiple", &self.multiple)
            .finish()
    }
}

impl NodeSpec for DatabaseLookup {
    const TYPE: &'static str = "database_lookup";
    const CATEGORY: Category = Category::Lookup;
    const ICON: &'static str = "database-zap";
    type Config = DatabaseLookupConfig;
    const DESCRIPTION: &'static str = "Adds to each record the values of the table row its key fields match, in a database table.";
    const EXAMPLE: &'static str = r#"- id: customer
  type: database_lookup
  connection: shop              # connections/shop.yaml, any database
  schema: sales                 # optional; else the server's search path
  table: customers
  keys:                         # field = column, every one must match
    - name: customer_id
      column: id                # default: the name
  values:                       # columns added to the record
    - column: name
      name: customer_name       # default: the column
    - column: segment
  missing: keep                 # no row: keep (values null, default),
                                # drop, or reject (error link)
  multiple: first               # several rows: first (default) or fail
"#;

    /// Checks the config; the database is only reached when the node runs.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        Ok(Box::new(Lookup::new(check(config)?)))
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
    /// Key fields and their columns.
    keys: Vec<FieldColumn>,
    /// Columns added.
    values: Vec<ValueColumn>,
    /// Records without a row.
    missing: Missing,
    /// Records with several rows.
    multiple: Multiple,
}

/// Checks the connection or login keys, the table name and both lists.
///
/// # Errors
/// The first problem, pointed at its key.
fn check(c: DatabaseLookupConfig) -> Result<Checked, Diagnostic> {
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
    if c.keys.is_empty() {
        return Err(
            Diagnostic::error("\"keys\" lists no field.").at_path(KeyPath::root().key("keys"))
        );
    }
    check_fields(&c.keys, "keys", &[])?;
    check_values(&c.values)?;
    Ok(Checked {
        source,
        schema: c.schema,
        table_name: c.table,
        table,
        keys: c.keys,
        values: c.values,
        missing: c.missing,
        multiple: c.multiple,
    })
}

/// Checks the `values` list: not empty, no blank column, no field name
/// twice.
///
/// # Errors
/// The first problem, pointed at it.
fn check_values(values: &[ValueColumn]) -> Result<(), Diagnostic> {
    let at = |i: usize, k: &str| KeyPath::root().key("values").index(i).key(k);
    if values.is_empty() {
        return Err(
            Diagnostic::error("\"values\" lists no column.").at_path(KeyPath::root().key("values"))
        );
    }
    for (i, v) in values.iter().enumerate() {
        if v.column.trim().is_empty() {
            return Err(
                Diagnostic::error("The column name can't be empty.").at_path(at(i, "column"))
            );
        }
        if v.name().trim().is_empty() {
            return Err(Diagnostic::error("The field name can't be empty.").at_path(at(i, "name")));
        }
        if values[..i].iter().any(|w| w.name() == v.name()) {
            return Err(Diagnostic::error(format!(
                "Field \"{}\" is added twice. Give one of them another \"name\".",
                v.name()
            ))
            .at_path(at(i, "name")));
        }
    }
    Ok(())
}
