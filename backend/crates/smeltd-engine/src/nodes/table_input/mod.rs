//! `table_input`: reads the records a SQL query returns from a database:
//! PostgreSQL, MySQL, MariaDB, SQLite or SQL Server.
//!
//! ```yaml
//! - id: orders
//!   type: table_input
//!   connection: shop              # connections/shop.yaml in the project
//!   sql: SELECT id, total, placed_at FROM orders
//! ```
//!
//! A PostgreSQL server can also be given by its login keys instead of a
//! connection:
//!
//! ```yaml
//!   host: db.internal
//!   port: 5432                    # default 5432
//!   database: shop
//!   user: etl
//!   password: ${secret:SHOP_DB}   # never written in the file itself
//!   sslmode: require              # disable, allow, prefer (default),
//!                                 # require, verify-ca, verify-full
//! ```
//!
//! The fields of the records are the columns of the query, in order, typed
//! from the column types: integers as integer, floating point numbers as
//! number, decimals as big_number (10 digits after the point), booleans,
//! dates, date-times as timestamp (values without a zone are taken as
//! UTC), JSON as json, bytes as binary, and text, uuids and times of day as
//! string. A column of any other type fails the node before any record is
//! read; cast it in the query. A decimal with more digits than a big_number
//! holds fails the node too: values are never rounded on the way in. SQL
//! Server `money` arrives as a number, so it is not exact; cast it to
//! `decimal(19,4)` when cents matter.
//!
//! SQLite keeps a type per value rather than per column. A column without a
//! declared type (an expression, or a declared `numeric`) takes the type of
//! its value in the first record, text when that is null; a value of
//! another type fails the node rather than being changed, except that
//! numbers read into a text column are written as text.
//!
//! Records are read as they arrive from the database, a batch at a time,
//! so a large result never sits in memory whole. The node runs as one copy:
//! copies would each run the query and repeat its records.

mod batch;
#[cfg(test)]
mod connection_tests;
mod mssql;
mod read;
#[cfg(test)]
mod server_tests;
mod sqlx_read;
#[cfg(test)]
mod tests;

use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

pub use super::postgres::SslMode;
use super::postgres::{Login, Server, default_port, not_blank};
use crate::connections::{Connection, ConnectionRef};
use crate::pipeline::Node;
use crate::registry::NodeSpec;
use read::Reader;

/// Node type marker.
pub struct TableInput;

/// Config of [`TableInput`]. Its `Debug` hides the password.
#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct TableInputConfig {
    /// The database to read from: the name of a connection file in the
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
    /// The query to run: one statement returning rows.
    pub sql: String,
}

impl std::fmt::Debug for TableInputConfig {
    /// Shows every key but the password, which reads `***` when set.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TableInputConfig")
            .field("connection", &self.connection)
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

impl NodeSpec for TableInput {
    const TYPE: &'static str = "table_input";
    type Config = TableInputConfig;
    const SINGLE_COPY: bool = true;

    /// Checks the config; the database is only reached when the node runs.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        Ok(Box::new(Reader::new(check(config)?)))
    }
}

/// Where the records come from.
pub(super) enum Source {
    /// A PostgreSQL server given by its login keys.
    Login(Box<Server>),
    /// A connection only named: the definition is checked outside a run,
    /// which reads the file.
    Named(String),
    /// A connection read from its file.
    Connection(Box<Connection>),
}

/// The checked config: where to connect and what to run.
pub(super) struct Checked {
    /// The database.
    source: Source,
    /// The query.
    sql: String,
}

/// Checks that either a connection or the login keys are given, not
/// both, that they fit, and that the query isn't blank.
///
/// # Errors
/// The first problem, pointed at its key.
fn check(c: TableInputConfig) -> Result<Checked, Diagnostic> {
    not_blank("sql", &c.sql)?;
    let source = match c.connection {
        Some(conn) => {
            let login = [
                ("host", c.host.is_some()),
                ("port", c.port.is_some()),
                ("database", c.database.is_some()),
                ("user", c.user.is_some()),
                ("password", c.password.is_some()),
                ("sslmode", c.sslmode.is_some()),
            ];
            if let Some((key, _)) = login.iter().find(|(_, given)| *given) {
                return Err(Diagnostic::error(format!(
                    "\"{key}\" can't be given with \"connection\": the connection says where to connect."
                ))
                .at_path(KeyPath::root().key(*key)));
            }
            connection(conn)?
        }
        None => {
            let host = needed("host", c.host.as_deref())?;
            let database = needed("database", c.database.as_deref())?;
            let user = needed("user", c.user.as_deref())?;
            Source::Login(Box::new(
                Login {
                    host,
                    port: c.port.unwrap_or_else(default_port),
                    database,
                    user,
                    password: c.password.as_deref(),
                    sslmode: c.sslmode.unwrap_or_default(),
                }
                .check()?,
            ))
        }
    };
    Ok(Checked { source, sql: c.sql })
}

/// The source of a `connection` key, its keys checked.
///
/// # Errors
/// The first problem of a read connection, at its key under `connection`.
fn connection(conn: ConnectionRef) -> Result<Source, Diagnostic> {
    match conn {
        ConnectionRef::Named(name) => Ok(Source::Named(name)),
        ConnectionRef::Resolved(conn) => {
            if let Some(p) = conn.problems().into_iter().next() {
                let mut at = KeyPath::root().key("connection");
                for part in p.key.split('.') {
                    at = at.key(part);
                }
                return Err(
                    Diagnostic::error(format!("{}: {}", conn.label(), p.message)).at_path(at),
                );
            }
            Ok(Source::Connection(conn))
        }
    }
}

/// The value of login key `key`, which must be given and not blank.
///
/// # Errors
/// The key is missing or blank, pointed at it.
fn needed<'a>(key: &str, value: Option<&'a str>) -> Result<&'a str, Diagnostic> {
    let value = value.ok_or_else(|| {
        Diagnostic::error(format!(
            "\"{key}\" is missing. Give \"connection\", or \"host\", \"database\" and \"user\"."
        ))
        .at_path(KeyPath::root().key(key))
    })?;
    not_blank(key, value)?;
    Ok(value)
}
