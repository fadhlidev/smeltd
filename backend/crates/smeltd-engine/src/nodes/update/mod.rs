//! `update`: updates the rows of a database table matched by
//! the keys of the incoming records.
//!
//! ```yaml
//! - id: update
//!   type: update
//!   connection: shop              # connections/shop.yaml, any database
//!   schema: sales                 # optional; else the connection's own
//!   table: customers
//!   keys:                         # fields matching rows, by column
//!     - name: id
//!       column: customer_id       # default: the name
//!   fields:                       # optional; default: every other field
//!     - name: name
//!   missing: ignore               # key matching no row: ignore | fail
//! ```//!
//! Instead of `connection`, the login keys of a PostgreSQL server can be
//! given (`host`, `port`, `database`, `user`, `password`, `sslmode`, as for
//! `table_input`); never both.
//!
//! On PostgreSQL (15 or later) the whole run is one transaction: records
//! stream into a temporary stage table through one binary bulk copy, then one `MERGE` updates the
//! matched rows. Records sharing a key count once, the last one winning.
//! A key matching no row is skipped, or with `missing: fail` fails the run
//! before anything changes. Columns left out keep their value.
//!
//! Values are converted as `table_output` converts them; a record with a
//! value that doesn't convert, or an empty (null) key, goes down the error
//! link (`bad_value`, `null_key`), or fails the node when there is none.
//! The records applied are sent on unchanged.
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
use super::postgres::keyed::{Action, Keyed, KeyedWriter, Missing};
use crate::connections::ConnectionRef;
use crate::pipeline::Node;
use crate::registry::{Category, NodeSpec};

/// Node type marker.
pub struct Update;

/// Config of [`Update`]. Its `Debug` hides the password.
#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct UpdateConfig {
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
    /// What to do with a record whose key matches no row.
    #[serde(default)]
    pub missing: Missing,
}

impl std::fmt::Debug for UpdateConfig {
    /// Shows every key but the password, which reads `***` when set.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("UpdateConfig")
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
            .field("missing", &self.missing)
            .finish()
    }
}

impl NodeSpec for Update {
    const TYPE: &'static str = "update";
    const CATEGORY: Category = Category::Output;
    const ICON: &'static str = "pencil";
    type Config = UpdateConfig;
    const DESCRIPTION: &'static str =
        "Updates the rows of a database table matched by the keys of the incoming records.";
    const EXAMPLE: &'static str = r#"- id: update
  type: update
  connection: shop              # connections/shop.yaml, any database
  schema: sales                 # optional; else the connection's own
  table: customers
  keys:                         # fields matching rows, by column
    - name: id
      column: customer_id       # default: the name
  fields:                       # optional; default: every other field
    - name: name
  missing: ignore               # key matching no row: ignore | fail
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
fn check(c: UpdateConfig) -> Result<Keyed, Diagnostic> {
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
        Action::Update(c.missing),
    )
}
