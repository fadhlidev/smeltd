//! Opening a connection: a pool of connections to the database, built from
//! the connection's keys alone (never from `PG*` or other environment the
//! drivers would otherwise read).

use std::time::Duration;

use smeltd_core::{Diagnostic, KeyPath};
use sqlx::mysql::{MySqlConnectOptions, MySqlPool, MySqlSslMode};
use sqlx::pool::PoolOptions;
use sqlx::postgres::{PgConnectOptions, PgPool, PgSslMode};
use sqlx::sqlite::{SqliteConnectOptions, SqlitePool};
use sqlx::{ConnectOptions as _, Database as SqlxDatabase};

use super::bigquery;
use super::clickhouse;
use super::config::{Connection, Driver, PoolConfig, SslMode};
use super::snowflake;
use super::sqlserver::{self, SqlServerPool};
use crate::dialect::Dialect;

/// A pool of connections to one database.
#[derive(Clone)]
pub enum Pool {
    /// PostgreSQL.
    Postgres(PgPool),
    /// MySQL or MariaDB.
    Mysql(MySqlPool),
    /// SQLite.
    Sqlite(SqlitePool),
    /// SQL Server.
    Sqlserver(SqlServerPool),
    /// ClickHouse: the client pools its HTTP connections itself.
    Clickhouse(Box<::clickhouse::Client>),
    /// Snowflake: the client pools its HTTP connections itself.
    Snowflake(Box<snowflake::Client>),
    /// BigQuery: the client pools its HTTP connections itself.
    Bigquery(Box<bigquery::Client>),
}

/// An opened connection: its pool plus what messages need.
#[derive(Clone)]
pub struct Database {
    /// The pool. Connections open on first use.
    pub pool: Pool,
    /// SQL the database speaks.
    pub dialect: Dialect,
    /// How messages name it (`connection "shop"`).
    pub label: String,
    /// `host:port` or the SQLite file, for messages.
    pub address: String,
}

impl std::fmt::Debug for Database {
    /// Names the database; the pool holds the password and isn't shown.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Database")
            .field("dialect", &self.dialect)
            .field("label", &self.label)
            .field("address", &self.address)
            .finish_non_exhaustive()
    }
}

/// The problem for an option the driver doesn't know.
pub(super) fn unknown_option(c: &Connection, key: &str, known: &str) -> Diagnostic {
    Diagnostic::error(format!(
        "{}: the option \"{key}\" isn't known for {}. Known: {known}.",
        c.label(),
        c.driver.name()
    ))
    .at_path(KeyPath::root().key("options").key(key))
}

impl Database {
    /// A pool for `c`. Nothing connects yet: the first statement does.
    ///
    /// # Errors
    /// A key that doesn't fit the type (see [`Connection::problems`]) or an
    /// option the driver doesn't know.
    pub fn open(c: &Connection) -> Result<Self, Diagnostic> {
        if let Some(p) = c.problems().into_iter().next() {
            let mut at = KeyPath::root();
            for part in p.key.split('.') {
                at = at.key(part);
            }
            return Err(Diagnostic::error(format!("{}: {}", c.label(), p.message)).at_path(at));
        }
        let pool = match c.driver {
            Driver::Postgres => Pool::Postgres(lazy(&c.pool, postgres(c))),
            Driver::Mysql | Driver::Mariadb => Pool::Mysql(lazy(&c.pool, mysql(c)?)),
            Driver::Sqlite => Pool::Sqlite(lazy(&c.pool, sqlite(c)?)),
            Driver::Sqlserver => Pool::Sqlserver(sqlserver::pool(c)?),
            Driver::Clickhouse => Pool::Clickhouse(Box::new(clickhouse::client(c)?)),
            Driver::Snowflake => Pool::Snowflake(Box::new(snowflake::client(c)?)),
            Driver::Bigquery => Pool::Bigquery(Box::new(bigquery::client(c)?)),
        };
        Ok(Self {
            pool,
            dialect: c.driver.into(),
            label: c.label(),
            address: c.address(),
        })
    }

    /// The problem for a failed connect or statement: what failed, where,
    /// and the driver's words as detail.
    pub fn fail(&self, what: &str, detail: impl std::fmt::Display) -> Diagnostic {
        Diagnostic::error(format!("{what} ({} at {}).", self.label, self.address))
            .with_detail(detail.to_string())
    }

    /// Closes every connection of the pool.
    pub async fn close(&self) {
        match &self.pool {
            Pool::Postgres(p) => p.close().await,
            Pool::Mysql(p) => p.close().await,
            Pool::Sqlite(p) => p.close().await,
            // bb8 and the HTTP clients close their connections when the
            // last handle drops.
            Pool::Sqlserver(_) | Pool::Clickhouse(_) | Pool::Snowflake(_) | Pool::Bigquery(_) => {}
        }
    }
}

/// A pool of `options` sized by `p`, connecting on first use.
fn lazy<DB: SqlxDatabase>(
    p: &PoolConfig,
    options: <DB::Connection as sqlx::Connection>::Options,
) -> sqlx::Pool<DB> {
    PoolOptions::<DB>::new()
        .max_connections(p.max)
        .min_connections(p.min)
        .acquire_timeout(Duration::from_secs(p.acquire_timeout))
        .idle_timeout(Duration::from_secs(p.idle_timeout))
        .connect_lazy_with(options)
}

/// PostgreSQL settings; `options` become run-time settings of the session.
fn postgres(c: &Connection) -> PgConnectOptions {
    let mode = match c.sslmode {
        SslMode::Disable => PgSslMode::Disable,
        SslMode::Allow => PgSslMode::Allow,
        SslMode::Prefer => PgSslMode::Prefer,
        SslMode::Require => PgSslMode::Require,
        SslMode::VerifyCa => PgSslMode::VerifyCa,
        SslMode::VerifyFull => PgSslMode::VerifyFull,
    };
    let mut o = PgConnectOptions::new_without_pgpass()
        .host(c.host.as_deref().unwrap_or_default())
        .port(c.port.unwrap_or(5432))
        .database(&c.database)
        .username(c.user.as_deref().unwrap_or_default())
        .ssl_mode(mode)
        .application_name("smeltd");
    if let Some(p) = &c.password {
        o = o.password(p);
    }
    if !c.options.is_empty() {
        o = o.options(c.options.iter());
    }
    o.disable_statement_logging()
}

/// MySQL and MariaDB settings; `charset` and `timezone` are the options.
///
/// # Errors
/// Any other option.
fn mysql(c: &Connection) -> Result<MySqlConnectOptions, Diagnostic> {
    let mode = match c.sslmode {
        SslMode::Disable => MySqlSslMode::Disabled,
        SslMode::Allow | SslMode::Prefer => MySqlSslMode::Preferred,
        SslMode::Require => MySqlSslMode::Required,
        SslMode::VerifyCa => MySqlSslMode::VerifyCa,
        SslMode::VerifyFull => MySqlSslMode::VerifyIdentity,
    };
    let mut o = MySqlConnectOptions::new()
        .host(c.host.as_deref().unwrap_or_default())
        .port(c.port.unwrap_or(3306))
        .database(&c.database)
        .username(c.user.as_deref().unwrap_or_default())
        .ssl_mode(mode);
    if let Some(p) = &c.password {
        o = o.password(p);
    }
    for (k, v) in &c.options {
        o = match k.as_str() {
            "charset" => o.charset(v),
            "timezone" => o.timezone(Some(v.clone())),
            _ => return Err(unknown_option(c, k, "charset, timezone")),
        };
    }
    Ok(o.disable_statement_logging())
}

/// SQLite settings: `database` is the file, created when missing; every
/// option is a pragma (`journal_mode: WAL`).
///
/// # Errors
/// An option name that isn't a plain word: pragmas are written into SQL.
fn sqlite(c: &Connection) -> Result<SqliteConnectOptions, Diagnostic> {
    let mut o = SqliteConnectOptions::new()
        .filename(&c.database)
        .create_if_missing(true)
        .busy_timeout(Duration::from_secs(c.pool.acquire_timeout));
    for (k, v) in &c.options {
        if k.is_empty() || !k.chars().all(|ch| ch.is_ascii_alphanumeric() || ch == '_') {
            return Err(unknown_option(c, k, "SQLite pragmas such as journal_mode"));
        }
        o = o.pragma(k.clone(), v.clone());
    }
    Ok(o.disable_statement_logging())
}
