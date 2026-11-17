//! `table_input`: reads the records a SQL query returns from a PostgreSQL
//! database.
//!
//! ```yaml
//! - id: orders
//!   type: table_input
//!   host: db.internal
//!   port: 5432                    # default 5432
//!   database: shop
//!   user: etl
//!   password: ${secret:SHOP_DB}   # never written in the file itself
//!   sslmode: require              # disable, allow, prefer (default),
//!                                 # require, verify-ca, verify-full
//!   sql: SELECT id, total, placed_at FROM orders WHERE placed_at >= now() - interval '1 day'
//! ```
//!
//! The fields of the records are the columns of the query, in order, typed
//! from the column types: `int2`/`int4`/`int8` as integer, `float4`/`float8`
//! as number, `numeric` as big_number (10 digits after the point), `bool`,
//! `date`, `timestamp`/`timestamptz` as timestamp (`timestamp` values are
//! taken as UTC), `json`/`jsonb` as json, `bytea` as binary, and `text`,
//! `varchar`, `char`, `name` and `uuid` as string. A column of any other
//! type fails the node before any record is read; cast it in the query
//! (`amount::text`). A `numeric` value with more digits than a big_number
//! holds fails the node too: values are never rounded on the way in.
//!
//! Records are read as they arrive from the database, a batch at a time,
//! so a large result never sits in memory whole. The node runs as one copy:
//! copies would each run the query and repeat its records.

mod columns;
mod read;
#[cfg(test)]
pub(crate) mod testdb;
#[cfg(test)]
mod tests;

use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};
use sqlx::postgres::{PgConnectOptions, PgSslMode};

use crate::pipeline::Node;
use crate::registry::NodeSpec;
use read::Reader;

/// Node type marker.
pub struct TableInput;

/// Config of [`TableInput`]. Its `Debug` hides the password.
#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct TableInputConfig {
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
    /// The query to run: one statement returning rows.
    pub sql: String,
}

impl std::fmt::Debug for TableInputConfig {
    /// Shows every key but the password, which reads `***` when set.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TableInputConfig")
            .field("host", &self.host)
            .field("port", &self.port)
            .field("database", &self.database)
            .field("user", &self.user)
            .field("password", &self.password.as_ref().map(|_| "***"))
            .field("sslmode", &self.sslmode)
            .field("sql", &self.sql)
            .finish()
    }
}

/// Default for `port`: the PostgreSQL port.
fn default_port() -> u16 {
    5432
}

/// How the connection is encrypted, from never to always with a checked
/// server certificate.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "kebab-case")]
pub enum SslMode {
    /// Never encrypt.
    Disable,
    /// Encrypt only when the server insists.
    Allow,
    /// Encrypt when the server can, else not.
    #[default]
    Prefer,
    /// Always encrypt; don't check the certificate.
    Require,
    /// Always encrypt; the certificate must be signed by a trusted authority.
    VerifyCa,
    /// Like `verify-ca`, and the certificate must name the host.
    VerifyFull,
}

impl From<SslMode> for PgSslMode {
    /// The driver's mode for `m`.
    fn from(m: SslMode) -> Self {
        match m {
            SslMode::Disable => Self::Disable,
            SslMode::Allow => Self::Allow,
            SslMode::Prefer => Self::Prefer,
            SslMode::Require => Self::Require,
            SslMode::VerifyCa => Self::VerifyCa,
            SslMode::VerifyFull => Self::VerifyFull,
        }
    }
}

impl NodeSpec for TableInput {
    const TYPE: &'static str = "table_input";
    type Config = TableInputConfig;
    const SINGLE_COPY: bool = true;

    /// Checks the config; the database is only reached when the node runs.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        Ok(Box::new(Reader::new(check(config)?)))
    }
}

/// The checked config: where to connect and what to run.
pub(super) struct Checked {
    /// Connection settings. Never logged or shown: they hold the password.
    options: PgConnectOptions,
    /// `host:port`, for messages.
    server: String,
    /// The query.
    sql: String,
}

/// Checks the keys serde can't: names that must not be blank, and the
/// port. Builds the connection settings from the config alone, never from
/// the `PG*` environment of the process.
///
/// # Errors
/// The first problem, pointed at its key.
fn check(c: TableInputConfig) -> Result<Checked, Diagnostic> {
    for (key, value) in [
        ("host", &c.host),
        ("database", &c.database),
        ("user", &c.user),
        ("sql", &c.sql),
    ] {
        if value.trim().is_empty() {
            return Err(Diagnostic::error(format!("\"{key}\" can't be empty."))
                .at_path(KeyPath::root().key(key)));
        }
    }
    if c.port == 0 {
        return Err(Diagnostic::error("\"port\" must be between 1 and 65535.")
            .at_path(KeyPath::root().key("port")));
    }
    let mut options = PgConnectOptions::new_without_pgpass()
        .host(&c.host)
        .port(c.port)
        .database(&c.database)
        .username(&c.user)
        .ssl_mode(c.sslmode.into())
        .application_name("smeltd");
    if let Some(p) = &c.password {
        options = options.password(p);
    }
    Ok(Checked {
        options,
        server: format!("{}:{}", c.host, c.port),
        sql: c.sql,
    })
}
