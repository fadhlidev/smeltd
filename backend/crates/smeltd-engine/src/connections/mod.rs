//! Connections: the databases nodes reach by name. A project keeps one file
//! per database in `connections/<name>.yaml`; a node says
//! `connection: <name>` instead of repeating the login keys.
//!
//! ```yaml
//! # connections/shop.yaml
//! type: postgres            # postgres, mysql, mariadb, sqlite, sqlserver,
//!                           # clickhouse, snowflake, bigquery
//! host: db.internal
//! port: 5432                # default per type
//! database: shop            # for sqlite: the database file
//! user: etl
//! password: ${secret:SHOP_DB}
//! sslmode: require          # disable, allow, prefer (default), require,
//!                           # verify-ca, verify-full
//! options:                  # driver settings, see `Connection::options`
//!   statement_timeout: "30000"
//! pool:
//!   max: 10                 # connections open at once (default 10)
//!   min: 0                  # kept open when idle (default 0)
//!   acquire_timeout: 30     # seconds to wait for a free one (default 30)
//!   idle_timeout: 600       # seconds an idle one stays open (default 600)
//! ```
//!
//! The run reads the file while it fills in `${...}` references
//! ([`resolve`]), so references inside it work as in the pipeline and
//! secret values are hidden from every message. A node then gets the whole
//! connection under its `connection` key.

pub(crate) mod bigquery;
mod check;
pub(crate) mod clickhouse;
mod config;
mod database;
#[cfg(test)]
mod database_tests;
mod inspect;
mod probe;
#[cfg(test)]
mod probe_tests;
pub(crate) mod resolve;
mod script;
pub(crate) mod snowflake;
mod sqlserver;
mod written;

pub use config::{Connection, ConnectionRef, Driver, PoolConfig, SslMode};
pub use database::{Database, Pool};
pub use probe::ColumnInfo;
pub use resolve::file;
pub(crate) use script::{offset, split};
pub use sqlserver::{Manager as SqlServerManager, SqlServerClient, SqlServerPool};
pub use written::{TYPES, check_written, keys};
