//! Where a database node connects: a project connection (any driver), or
//! the login keys of a PostgreSQL server written into the node itself.
//!
//! Every database node takes the same keys, `connection` or `host`,
//! `port`, `database`, `user`, `password`, `sslmode`, and checks them here
//! the same way: one of the two, never both.

use smeltd_core::{Diagnostic, KeyPath};

use super::postgres::{Login, Server, SslMode, default_port, not_blank};
use crate::connections::{Connection, ConnectionRef, Database};

/// The login keys of a node, as given (all optional: a connection replaces
/// them).
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct LoginKeys<'a> {
    /// `host`.
    pub host: Option<&'a str>,
    /// `port`.
    pub port: Option<u16>,
    /// `database`.
    pub database: Option<&'a str>,
    /// `user`.
    pub user: Option<&'a str>,
    /// `password`.
    pub password: Option<&'a str>,
    /// `sslmode`.
    pub sslmode: Option<SslMode>,
}

/// Where a node connects.
pub(crate) enum Source {
    /// A PostgreSQL server given by its login keys.
    Login(Box<Server>),
    /// A connection only named: the definition is checked outside a run,
    /// which reads the file.
    Named(String),
    /// A connection read from its file.
    Connection(Box<Connection>),
}

impl Source {
    /// Checks that either `connection` or the login keys are given, not
    /// both, and that they fit.
    ///
    /// # Errors
    /// The first problem, pointed at its key (under `connection` for a
    /// problem of a read connection).
    pub(crate) fn check(
        connection: Option<ConnectionRef>,
        login: LoginKeys<'_>,
    ) -> Result<Self, Diagnostic> {
        match connection {
            Some(conn) => {
                let given = [
                    ("host", login.host.is_some()),
                    ("port", login.port.is_some()),
                    ("database", login.database.is_some()),
                    ("user", login.user.is_some()),
                    ("password", login.password.is_some()),
                    ("sslmode", login.sslmode.is_some()),
                ];
                if let Some((key, _)) = given.iter().find(|(_, g)| *g) {
                    return Err(Diagnostic::error(format!(
                        "\"{key}\" can't be given with \"connection\": the connection says where to connect."
                    ))
                    .at_path(KeyPath::root().key(*key)));
                }
                Self::of_connection(conn)
            }
            None => {
                let host = needed("host", login.host)?;
                let database = needed("database", login.database)?;
                let user = needed("user", login.user)?;
                Ok(Self::Login(Box::new(
                    Login {
                        host,
                        port: login.port.unwrap_or_else(default_port),
                        database,
                        user,
                        password: login.password,
                        sslmode: login.sslmode.unwrap_or_default(),
                    }
                    .check()?,
                )))
            }
        }
    }

    /// The source of a `connection` key, its keys checked.
    ///
    /// # Errors
    /// The first problem of a read connection, at its key under
    /// `connection`.
    fn of_connection(conn: ConnectionRef) -> Result<Self, Diagnostic> {
        match conn {
            ConnectionRef::Named(name) => Ok(Self::Named(name)),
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
                Ok(Self::Connection(conn))
            }
        }
    }
}

/// The error of a run whose connection was only named: runs outside a
/// project never read connection files.
pub(crate) fn not_read(name: &str) -> Diagnostic {
    Diagnostic::error(format!(
        "connection \"{name}\" wasn't read: run the pipeline from its project."
    ))
    .at_path(KeyPath::root().key("connection"))
}

/// The error of a pool that couldn't hand out a connection.
pub(crate) fn connect_failed(db: &Database, e: impl std::fmt::Display) -> Diagnostic {
    db.fail("Could not connect to the database", e)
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
