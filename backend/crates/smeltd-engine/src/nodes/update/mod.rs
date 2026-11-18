//! `update`: updates the rows of a PostgreSQL table matched by
//! the keys of the incoming records.
//!
//! ```yaml
//! - id: update
//!   type: update
//!   host: db.internal
//!   port: 5432                    # default 5432
//!   database: shop
//!   user: etl
//!   password: ${secret:SHOP_DB}   # never written in the file itself
//!   sslmode: require              # as for table_input
//!   schema: sales                 # optional; else the server's search path
//!   table: customers
//!   keys:                         # fields matching rows, by column
//!     - name: id
//!       column: customer_id       # default: the name
//!   fields:                       # optional; default: every other field
//!     - name: name
//!   missing: ignore               # key matching no row: ignore | fail
//! ```
//!
//! The whole run is one transaction: records stream into a temporary
//! stage table through one binary bulk copy, then one `MERGE` updates the
//! matched rows. Records sharing a key count once, the last one winning.
//! A key matching no row is skipped, or with `missing: fail` fails the run
//! before anything changes. Columns left out keep their value.
//!
//! Values are converted as `table_output` converts them; a record with a
//! value that doesn't convert, or an empty (null) key, goes down the error
//! link (`bad_value`, `null_key`), or fails the node when there is none.
//! The records applied are sent on unchanged. Needs PostgreSQL 15 or
//! later.

#[cfg(test)]
mod tests;

use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::Diagnostic;

use super::postgres::fields::FieldColumn;
use super::postgres::keyed::{Action, Keyed, KeyedWriter, Missing, check_keys};
use super::postgres::{Login, SslMode, TableRef, default_port};
use crate::pipeline::Node;
use crate::registry::NodeSpec;

/// Node type marker.
pub struct Update;

/// Config of [`Update`]. Its `Debug` hides the password.
#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct UpdateConfig {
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
    type Config = UpdateConfig;
    const SINGLE_COPY: bool = true;

    /// Checks the config; the database is only reached when the node runs.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        Ok(Box::new(KeyedWriter::new(check(config)?)))
    }
}

/// Checks the login keys, the table name and the field lists.
///
/// # Errors
/// The first problem, pointed at its key.
fn check(c: UpdateConfig) -> Result<Keyed, Diagnostic> {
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
    check_keys(&c.keys, c.fields.as_deref())?;
    Ok(Keyed {
        server,
        table,
        action: Action::Update(c.missing),
        keys: c.keys,
        fields: c.fields,
    })
}
