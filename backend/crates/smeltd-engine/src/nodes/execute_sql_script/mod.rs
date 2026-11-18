//! `execute_sql_script`: runs SQL statements on a PostgreSQL database,
//! once per run or once per record with values taken from the record.
//!
//! ```yaml
//! - id: archive
//!   type: execute_sql_script
//!   host: db.internal
//!   port: 5432                    # default 5432
//!   database: shop
//!   user: etl
//!   password: ${secret:SHOP_DB}   # never written in the file itself
//!   sslmode: require              # as for table_input
//!   sql: UPDATE orders SET archived = true WHERE id = $1 AND region = $2
//!   each_record: true             # default false: run once
//!   params:                       # fields bound to $1, $2, ... in order
//!     - name: order_id
//!     - name: region
//!   transaction: true             # default true
//! ```
//!
//! With `each_record: false` the script (any number of statements,
//! separated by `;`) runs once when the node starts, then incoming records
//! pass on untouched; with no incoming link the node only runs the script.
//! `params` can't be used then: write the values into the script, with
//! `${...}` variables if they change from run to run.
//!
//! With `each_record: true` the SQL runs once for every incoming record,
//! then the record passes on. With `params` it must be a single statement:
//! the database works out the type of each `$n` and the field values are
//! converted to it as `table_output` converts them; a value that doesn't
//! convert sends the record down the error link (`bad_value`) without
//! running anything for it. Empty values bind as NULL.
//!
//! Each record costs one round-trip to the server, so `each_record` suits
//! a few thousand records per second at most. To write many records, use
//! `table_output` or `upsert`, which send whole batches at once.
//!
//! With `transaction: true` everything the node runs is one transaction,
//! committed once the last record is done: a failing statement fails the
//! node and leaves the database as it was. Set it to false for statements
//! a transaction refuses (`VACUUM`, `CREATE INDEX CONCURRENTLY`); each
//! statement is then committed on its own. The node runs as one copy, so
//! statements run in record order.

mod params;
mod run;
#[cfg(test)]
mod tests;

use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

pub use super::postgres::SslMode;
use super::postgres::{Login, Server, default_port, not_blank};
use crate::pipeline::Node;
use crate::registry::NodeSpec;
use run::Script;

/// Node type marker.
pub struct ExecuteSqlScript;

/// One field bound to a `$n` parameter.
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Param {
    /// Incoming field.
    pub name: String,
}

/// Config of [`ExecuteSqlScript`]. Its `Debug` hides the password.
#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ExecuteSqlScriptConfig {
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
    /// The statements to run.
    pub sql: String,
    /// Run the SQL once per incoming record instead of once per run.
    #[serde(default)]
    pub each_record: bool,
    /// Fields bound to `$1`, `$2`, ... (only with `each_record`).
    #[serde(default)]
    pub params: Vec<Param>,
    /// Run everything in one transaction.
    #[serde(default = "yes")]
    pub transaction: bool,
}

/// Default of `transaction`.
fn yes() -> bool {
    true
}

impl std::fmt::Debug for ExecuteSqlScriptConfig {
    /// Shows every key but the password, which reads `***` when set.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ExecuteSqlScriptConfig")
            .field("host", &self.host)
            .field("port", &self.port)
            .field("database", &self.database)
            .field("user", &self.user)
            .field("password", &self.password.as_ref().map(|_| "***"))
            .field("sslmode", &self.sslmode)
            .field("sql", &self.sql)
            .field("each_record", &self.each_record)
            .field("params", &self.params)
            .field("transaction", &self.transaction)
            .finish()
    }
}

impl NodeSpec for ExecuteSqlScript {
    const TYPE: &'static str = "execute_sql_script";
    type Config = ExecuteSqlScriptConfig;
    const SINGLE_COPY: bool = true;

    /// Checks the config; the database is only reached when the node runs.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        Ok(Box::new(Script::new(check(config)?)))
    }
}

/// The checked config.
pub(super) struct Checked {
    /// The server, logged in.
    server: Server,
    /// The statements.
    sql: String,
    /// Once per record.
    each_record: bool,
    /// Bound fields.
    params: Vec<Param>,
    /// One transaction.
    transaction: bool,
}

/// Checks the login keys, the SQL, and the parameter list.
///
/// # Errors
/// The first problem, pointed at its key.
fn check(c: ExecuteSqlScriptConfig) -> Result<Checked, Diagnostic> {
    let server = Login {
        host: &c.host,
        port: c.port,
        database: &c.database,
        user: &c.user,
        password: c.password.as_deref(),
        sslmode: c.sslmode,
    }
    .check()?;
    not_blank("sql", &c.sql)?;
    if !c.each_record && !c.params.is_empty() {
        return Err(Diagnostic::error(
            "\"params\" binds record values, so it needs \"each_record: true\".",
        )
        .with_detail("To run the script once, write the values into it (with ${...} variables).")
        .at_path(KeyPath::root().key("params")));
    }
    for (i, p) in c.params.iter().enumerate() {
        if p.name.trim().is_empty() {
            return Err(Diagnostic::error("The field name can't be empty.")
                .at_path(KeyPath::root().key("params").index(i).key("name")));
        }
    }
    Ok(Checked {
        server,
        sql: c.sql,
        each_record: c.each_record,
        params: c.params,
        transaction: c.transaction,
    })
}
