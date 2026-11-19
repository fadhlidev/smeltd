//! SQL Server connections: a bb8 pool of tiberius clients over tokio TCP.

use std::time::Duration;

use bb8::ManageConnection;
use smeltd_core::Diagnostic;
use tiberius::{AuthMethod, Client, Config, EncryptionLevel};
use tokio::net::TcpStream;
use tokio_util::compat::{Compat, TokioAsyncWriteCompatExt as _};

use super::config::{Connection, SslMode};
use super::database::unknown_option;

/// One SQL Server connection.
pub type SqlServerClient = Client<Compat<TcpStream>>;

/// A pool of SQL Server connections.
pub type SqlServerPool = bb8::Pool<Manager>;

/// Opens SQL Server connections for bb8 from one fixed configuration.
pub struct Manager {
    /// Where and how to connect, password included.
    config: Config,
}

impl std::fmt::Debug for Manager {
    /// Shows the address only; the configuration holds the password.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Manager")
            .field("address", &self.config.get_addr())
            .finish_non_exhaustive()
    }
}

impl ManageConnection for Manager {
    type Connection = SqlServerClient;
    type Error = tiberius::error::Error;

    /// Opens a TCP connection and logs in.
    async fn connect(&self) -> Result<Self::Connection, Self::Error> {
        let tcp = TcpStream::connect(self.config.get_addr()).await?;
        tcp.set_nodelay(true)?;
        Client::connect(self.config.clone(), tcp.compat_write()).await
    }

    /// Checks a connection with `SELECT 1` before handing it out again.
    async fn is_valid(&self, conn: &mut Self::Connection) -> Result<(), Self::Error> {
        conn.simple_query("SELECT 1").await?.into_row().await?;
        Ok(())
    }

    /// tiberius reports broken connections on their next use instead.
    fn has_broken(&self, _: &mut Self::Connection) -> bool {
        false
    }
}

/// The driver settings for `c`. `sslmode` maps to the nearest encryption
/// level: `disable` sends nothing encrypted, `allow`/`prefer` encrypt the
/// login (and everything when the server requires it), `require`
/// encrypts all without checking the certificate, `verify-*` check it.
///
/// # Errors
/// Options other than `instance` and `application_name`.
pub fn config(c: &Connection) -> Result<Config, Diagnostic> {
    let mut cfg = Config::new();
    cfg.host(c.host.as_deref().unwrap_or_default());
    cfg.port(c.port.unwrap_or(1433));
    cfg.database(&c.database);
    cfg.application_name("smeltd");
    cfg.authentication(AuthMethod::sql_server(
        c.user.as_deref().unwrap_or_default(),
        c.password.as_deref().unwrap_or_default(),
    ));
    let (level, trust) = match c.sslmode {
        SslMode::Disable => (EncryptionLevel::NotSupported, true),
        SslMode::Allow | SslMode::Prefer => (EncryptionLevel::Off, true),
        SslMode::Require => (EncryptionLevel::Required, true),
        SslMode::VerifyCa | SslMode::VerifyFull => (EncryptionLevel::Required, false),
    };
    cfg.encryption(level);
    if trust {
        cfg.trust_cert();
    }
    for (k, v) in &c.options {
        match k.as_str() {
            "instance" => cfg.instance_name(v),
            "application_name" => cfg.application_name(v),
            _ => return Err(unknown_option(c, k, "instance, application_name")),
        }
    }
    Ok(cfg)
}

/// A pool for `c`, connecting on first use.
///
/// # Errors
/// See [`config`].
pub fn pool(c: &Connection) -> Result<SqlServerPool, Diagnostic> {
    let manager = Manager { config: config(c)? };
    Ok(bb8::Pool::builder()
        .max_size(c.pool.max)
        .min_idle(Some(c.pool.min).filter(|m| *m > 0))
        .connection_timeout(Duration::from_secs(c.pool.acquire_timeout))
        .idle_timeout(Some(Duration::from_secs(c.pool.idle_timeout)))
        .build_unchecked(manager))
}
