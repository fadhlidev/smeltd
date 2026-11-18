//! What the PostgreSQL nodes share: the login keys of their config, how a
//! connection is opened without leaking the password, and how names are
//! quoted into statements.

pub(crate) mod columns;
pub(crate) mod copy;
pub(crate) mod feed;
pub(crate) mod fields;
pub(crate) mod keyed;
mod kind;
pub(crate) mod plan;
#[cfg(test)]
pub(crate) mod testdb;

pub(crate) use kind::Kind;

use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};
use sqlx::postgres::{PgConnectOptions, PgConnection, PgSslMode};
use sqlx::{ConnectOptions as _, Connection as _};

/// Default for `port`: the PostgreSQL port.
pub(crate) fn default_port() -> u16 {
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

/// The login keys of a node's config, borrowed for checking.
pub(crate) struct Login<'a> {
    /// Host name or address.
    pub host: &'a str,
    /// Port.
    pub port: u16,
    /// Database.
    pub database: &'a str,
    /// User.
    pub user: &'a str,
    /// Password, if any.
    pub password: Option<&'a str>,
    /// Encryption.
    pub sslmode: SslMode,
}

/// Where to connect, checked. Never logged or shown: it holds the password.
#[derive(Clone)]
pub(crate) struct Server {
    /// Connection settings.
    options: PgConnectOptions,
    /// `host:port`, for messages.
    address: String,
}

/// Fails at `key` when `value` is blank.
///
/// # Errors
/// `"<key>" can't be empty.`, pointed at the key.
pub(crate) fn not_blank(key: &str, value: &str) -> Result<(), Diagnostic> {
    if value.trim().is_empty() {
        return Err(Diagnostic::error(format!("\"{key}\" can't be empty."))
            .at_path(KeyPath::root().key(key)));
    }
    Ok(())
}

impl Login<'_> {
    /// Checks the keys serde can't (names not blank, port not 0) and builds
    /// the connection settings from the config alone, never from the `PG*`
    /// environment of the process.
    ///
    /// # Errors
    /// The first problem, pointed at its key.
    pub(crate) fn check(&self) -> Result<Server, Diagnostic> {
        for (key, value) in [
            ("host", self.host),
            ("database", self.database),
            ("user", self.user),
        ] {
            not_blank(key, value)?;
        }
        if self.port == 0 {
            return Err(Diagnostic::error("\"port\" must be between 1 and 65535.")
                .at_path(KeyPath::root().key("port")));
        }
        let mut options = PgConnectOptions::new_without_pgpass()
            .host(self.host)
            .port(self.port)
            .database(self.database)
            .username(self.user)
            .ssl_mode(self.sslmode.into())
            .application_name("smeltd");
        if let Some(p) = self.password {
            options = options.password(p);
        }
        Ok(Server {
            options,
            address: format!("{}:{}", self.host, self.port),
        })
    }
}

impl Server {
    /// Opens a connection. Statements aren't logged: they may quote values
    /// that are nobody else's business.
    ///
    /// # Errors
    /// The server can't be reached or refuses the login; the message names
    /// the server, never the password.
    pub(crate) async fn connect(&self) -> Result<PgConnection, Diagnostic> {
        let options = self.options.clone().disable_statement_logging();
        PgConnection::connect_with(&options).await.map_err(|e| {
            Diagnostic::error(format!(
                "Could not connect to the database at {}.",
                self.address
            ))
            .with_detail(e.to_string())
        })
    }
}

/// A table as named in a node's config.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct TableRef {
    /// As written in messages (`sales.orders`).
    pub name: String,
    /// Quoted for statements (`"sales"."orders"`).
    pub sql: String,
}

impl TableRef {
    /// The `table` in `schema` (or the server's search path).
    ///
    /// # Errors
    /// A blank `table` or `schema`, pointed at its key.
    pub(crate) fn check(schema: Option<&str>, table: &str) -> Result<Self, Diagnostic> {
        not_blank("table", table)?;
        Ok(match schema {
            Some(s) => {
                not_blank("schema", s)?;
                Self {
                    name: format!("{s}.{table}"),
                    sql: format!("{}.{}", quote(s), quote(table)),
                }
            }
            None => Self {
                name: table.to_owned(),
                sql: quote(table),
            },
        })
    }
}

/// Closes `conn` politely. Only the server's log cares, so a failure is
/// ignored.
pub(crate) async fn close(conn: PgConnection) {
    let _ = conn.close().await;
}

/// `name` as a quoted SQL identifier: kept exactly as written (case and
/// all), with inner double quotes doubled.
pub(crate) fn quote(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Names are quoted as written, inner quotes doubled.
    #[test]
    fn quotes_names() {
        assert_eq!(quote("orders"), "\"orders\"");
        assert_eq!(quote("Big \"One\""), "\"Big \"\"One\"\"\"");
        assert_eq!(quote(""), "\"\"");
    }

    /// Every ssl mode maps to the driver's mode of the same name.
    #[test]
    fn maps_ssl_modes() {
        for (m, want) in [
            (SslMode::Disable, "Disable"),
            (SslMode::Allow, "Allow"),
            (SslMode::Prefer, "Prefer"),
            (SslMode::Require, "Require"),
            (SslMode::VerifyCa, "VerifyCa"),
            (SslMode::VerifyFull, "VerifyFull"),
        ] {
            assert_eq!(format!("{:?}", PgSslMode::from(m)), want);
        }
    }

    /// Tables are named plainly in messages and quoted in statements.
    #[test]
    fn table_refs() {
        let t = TableRef::check(Some("Sales"), "orders").expect("ok");
        assert_eq!(t.name, "Sales.orders");
        assert_eq!(t.sql, "\"Sales\".\"orders\"");
        assert_eq!(TableRef::check(None, "t").expect("ok").sql, "\"t\"");
        let d = TableRef::check(Some(" "), "t").expect_err("schema");
        assert_eq!(d.location.path.expect("path").to_string(), "schema");
        let d = TableRef::check(None, "").expect_err("table");
        assert_eq!(d.location.path.expect("path").to_string(), "table");
    }

    /// Blank names and port 0 are refused at their key.
    #[test]
    fn checks_login() {
        let ok = Login {
            host: "db",
            port: 5432,
            database: "d",
            user: "u",
            password: None,
            sslmode: SslMode::Prefer,
        };
        assert!(ok.check().is_ok());
        let d = Login { port: 0, ..ok }.check().err().expect("port");
        assert_eq!(d.location.path.expect("path").to_string(), "port");
        let d = Login { user: " ", ..ok }.check().err().expect("user");
        assert_eq!(d.summary, "\"user\" can't be empty.");
    }
}
