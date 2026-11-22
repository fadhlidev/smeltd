//! `upsert`: inserts the incoming records into a database
//! table, or updates the rows their keys already match.
//!
//! ```yaml
//! - id: upsert
//!   type: upsert
//!   connection: shop              # connections/shop.yaml, any database
//!   schema: sales                 # optional; else the connection's own
//!   table: customers
//!   keys:                         # fields matching rows, by column
//!     - name: id
//!       column: customer_id       # default: the name
//!   fields:                       # optional; default: every other field
//!     - name: name
//!   update: true                  # update matched rows (default true);
//!                                 # false only inserts new keys
//! ```//!
//! Instead of `connection`, the login keys of a PostgreSQL server can be
//! given (`host`, `port`, `database`, `user`, `password`, `sslmode`, as for
//! `table_input`); never both.
//!
//! On PostgreSQL (15 or later) the whole run is one transaction: records
//! stream into a temporary stage table through one binary bulk copy, then one `MERGE` inserts the
//! keys the table lacks and updates the rows it has. Records sharing a key
//! count once, the last one winning, as if applied in order. Either every
//! record is applied when the run ends or (on any failure) none is.
//!
//! Values are converted to each column's type as `table_output` converts
//! them; a record with a value that doesn't convert, or with an empty
//! (null) key, goes down the error link (`bad_value`, `null_key`), or
//! fails the node when there is none. Columns left out keep their value
//! on update and get their default on insert. The records applied are
//! sent on unchanged.
//!
//! On MySQL, MariaDB, SQLite and SQL Server the records go into temporary
//! tables instead (SQL Server bulk loads them when the values fit, the
//! others use insert statements), then plain statements apply
//! the last record of each key, all in one transaction too.

#[cfg(test)]
mod tests;

use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::Diagnostic;

use super::db_source::LoginKeys;
use super::postgres::SslMode;
use super::postgres::fields::FieldColumn;
use super::postgres::keyed::{Action, Keyed, KeyedWriter};
use crate::connections::ConnectionRef;
use crate::pipeline::Node;
use crate::registry::{Category, NodeSpec};

/// Default for `update`.
fn yes() -> bool {
    true
}

/// Node type marker.
pub struct Upsert;

/// Config of [`Upsert`]. Its `Debug` hides the password.
#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct UpsertConfig {
    /// The database to change: the name of a connection file in the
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
    /// Table to change. It must exist.
    pub table: String,
    /// Fields whose values match rows, and the columns they match.
    pub keys: Vec<FieldColumn>,
    /// Fields written besides the keys, and their columns; every other
    /// incoming field to the column of its name when left out.
    #[serde(default)]
    pub fields: Option<Vec<FieldColumn>>,
    /// Update the rows matched by a key; when false, records whose key
    /// is already in the table are left out.
    #[serde(default = "yes")]
    pub update: bool,
}

impl std::fmt::Debug for UpsertConfig {
    /// Shows every key but the password, which reads `***` when set.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("UpsertConfig")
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
            .field("fields", &self.fields)
            .field("update", &self.update)
            .finish()
    }
}

impl NodeSpec for Upsert {
    const TYPE: &'static str = "upsert";
    const CATEGORY: Category = Category::Output;
    const ICON: &'static str = "database-backup";
    type Config = UpsertConfig;
    const DESCRIPTION: &'static str = "Inserts the incoming records into a database table, or updates the rows their keys already match.";
    const EXAMPLE: &'static str = r#"- id: upsert
  type: upsert
  connection: shop              # connections/shop.yaml, any database
  schema: sales                 # optional; else the connection's own
  table: customers
  keys:                         # fields matching rows, by column
    - name: id
      column: customer_id       # default: the name
  fields:                       # optional; default: every other field
    - name: name
  update: true                  # update matched rows (default true);
                                # false only inserts new keys
"#;
    const SINGLE_COPY: bool = true;

    /// Checks the config; the database is only reached when the node runs.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        Ok(Box::new(KeyedWriter::new(check(config)?)))
    }
}

/// Checks where to connect, the table name and the field lists.
///
/// # Errors
/// The first problem, pointed at its key.
fn check(c: UpsertConfig) -> Result<Keyed, Diagnostic> {
    let login = LoginKeys {
        host: c.host.as_deref(),
        port: c.port,
        database: c.database.as_deref(),
        user: c.user.as_deref(),
        password: c.password.as_deref(),
        sslmode: c.sslmode,
    };
    Keyed::check(
        c.connection,
        login,
        c.schema,
        c.table,
        c.keys,
        c.fields,
        Action::Upsert { update: c.update },
    )
}
