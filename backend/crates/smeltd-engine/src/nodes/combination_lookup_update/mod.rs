//! `combination_lookup_update`: maintains a junk dimension table in a database,
//! looking up a combination of natural key fields and returning (or inserting)
//! its surrogate technical key.
//!
//! ```yaml
//! - id: junk_dim
//!   type: combination_lookup_update
//!   connection: dwh
//!   table: dim_flags
//!   keys:
//!     - { name: is_vip }
//!     - { name: channel }
//!   technical_key: flag_key
//!   update: true                  # insert missing combinations (default true)
//!   cache_size: 10000             # in-memory key cache (0 disables)
//! ```

mod exec;
#[cfg(test)]
mod tests;

use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use super::db_source::{LoginKeys, Source};
use super::postgres::fields::{FieldColumn, check_fields};
use super::postgres::{SslMode, TableRef, not_blank};
use crate::connections::ConnectionRef;
use crate::pipeline::Node;
use crate::registry::{Category, NodeSpec};
use exec::Runner;

/// Default in-memory key cache size.
const DEFAULT_CACHE_SIZE: usize = 10_000;

/// Node type marker.
pub struct CombinationLookupUpdate;

/// Config of [`CombinationLookupUpdate`]. Its `Debug` hides the password.
#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct CombinationLookupUpdateConfig {
    /// Target database connection (`connections/<name>.yaml`). Leave out to
    /// supply inline PostgreSQL login keys instead.
    #[serde(default)]
    pub connection: Option<ConnectionRef>,
    /// PostgreSQL host (without `connection`).
    #[serde(default)]
    pub host: Option<String>,
    /// PostgreSQL port; 5432 when omitted.
    #[serde(default)]
    pub port: Option<u16>,
    /// PostgreSQL database name (without `connection`).
    #[serde(default)]
    pub database: Option<String>,
    /// PostgreSQL username (without `connection`).
    #[serde(default)]
    pub user: Option<String>,
    /// PostgreSQL password (use `${secret:NAME}`).
    #[serde(default)]
    pub password: Option<String>,
    /// PostgreSQL SSL mode.
    #[serde(default)]
    pub sslmode: Option<SslMode>,
    /// Optional schema qualifying `table`.
    #[serde(default)]
    pub schema: Option<String>,
    /// Target junk dimension table name.
    pub table: String,
    /// Natural key fields whose combination identifies one dimension row.
    pub keys: Vec<FieldColumn>,
    /// Surrogate technical key column in `table`.
    pub technical_key: String,
    /// Output field name added to records (defaults to `technical_key`).
    #[serde(default)]
    pub technical_key_field: Option<String>,
    /// Insert missing combinations when `true` (default `true`); `false` only looks up.
    #[serde(default = "yes")]
    pub update: bool,
    /// Optional CRC32 hash column in `table` to speed up combination lookup.
    #[serde(default)]
    pub hash_field: Option<String>,
    /// Optional timestamp column in `table` populated with current UTC time on insert.
    #[serde(default)]
    pub last_update_field: Option<String>,
    /// Drop the `keys` fields from output records after attaching `technical_key_field`.
    #[serde(default)]
    pub replace_fields: bool,
    /// Max entries kept in the in-memory lookup cache (default `10000`; `0` disables).
    #[serde(default = "default_cache_size")]
    pub cache_size: usize,
    /// Wrap writes in a single transaction (default `true`).
    #[serde(default = "yes")]
    pub transaction: bool,
}

/// Default `true`.
fn yes() -> bool {
    true
}

/// Default `cache_size`.
fn default_cache_size() -> usize {
    DEFAULT_CACHE_SIZE
}

impl std::fmt::Debug for CombinationLookupUpdateConfig {
    /// Prints every field except `password`.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CombinationLookupUpdateConfig")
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
            .field("technical_key", &self.technical_key)
            .field("technical_key_field", &self.technical_key_field)
            .field("update", &self.update)
            .field("hash_field", &self.hash_field)
            .field("last_update_field", &self.last_update_field)
            .field("replace_fields", &self.replace_fields)
            .field("cache_size", &self.cache_size)
            .field("transaction", &self.transaction)
            .finish()
    }
}

impl NodeSpec for CombinationLookupUpdate {
    const TYPE: &'static str = "combination_lookup_update";
    const CATEGORY: Category = Category::Lookup;
    const ICON: &'static str = "key-round";
    const SINGLE_COPY: bool = true;
    type Config = CombinationLookupUpdateConfig;
    const DESCRIPTION: &'static str = "Looks up or inserts combinations of key fields in a junk dimension table, returning the surrogate key.";
    const EXAMPLE: &'static str = r#"- id: junk_dim
  type: combination_lookup_update
  connection: dwh
  table: dim_flags
  keys:
    - { name: is_vip }
    - { name: channel }
  technical_key: flag_key
"#;

    /// Validates connection, table, keys, and technical key names.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        Ok(Box::new(Runner::new(check(config)?)))
    }
}

/// Validated configuration passed to [`Runner`].
pub(super) struct Checked {
    /// Database source.
    pub source: Source,
    /// Optional schema qualifying `table`.
    pub schema: Option<String>,
    /// Target table name.
    pub table: String,
    /// Natural key mappings.
    pub keys: Vec<FieldColumn>,
    /// Surrogate key column in the table.
    pub technical_key: String,
    /// Output field name for the surrogate key.
    pub technical_key_field: String,
    /// Insert missing combinations when `true`.
    pub update: bool,
    /// Optional CRC32 hash column.
    pub hash_field: Option<String>,
    /// Optional UTC last-update column.
    pub last_update_field: Option<String>,
    /// Whether to drop key fields from output.
    pub replace_fields: bool,
    /// In-memory cache limit.
    pub cache_size: usize,
    /// Run inside one transaction.
    pub transaction: bool,
}

/// Validates `config`.
///
/// # Errors
/// Bad connection, blank table/keys/technical_key, or empty optional column names.
fn check(config: CombinationLookupUpdateConfig) -> Result<Checked, Diagnostic> {
    let source = Source::check(
        config.connection,
        LoginKeys {
            host: config.host.as_deref(),
            port: config.port,
            database: config.database.as_deref(),
            user: config.user.as_deref(),
            password: config.password.as_deref(),
            sslmode: config.sslmode,
        },
    )?;
    TableRef::check(config.schema.as_deref(), &config.table)?;
    check_fields(&config.keys, "keys", &[])?;
    not_blank("technical_key", &config.technical_key)?;
    let technical_key_field = match config.technical_key_field {
        Some(f) => {
            not_blank("technical_key_field", &f)?;
            f
        }
        None => config.technical_key.clone(),
    };
    if let Some(ref h) = config.hash_field {
        not_blank("hash_field", h)?;
    }
    if let Some(ref u) = config.last_update_field {
        not_blank("last_update_field", u)?;
    }
    if config.keys.is_empty() {
        return Err(Diagnostic::error("\"keys\" needs at least one key field.")
            .at_path(KeyPath::root().key("keys")));
    }
    Ok(Checked {
        source,
        schema: config.schema,
        table: config.table,
        keys: config.keys,
        technical_key: config.technical_key,
        technical_key_field,
        update: config.update,
        hash_field: config.hash_field,
        last_update_field: config.last_update_field,
        replace_fields: config.replace_fields,
        cache_size: config.cache_size,
        transaction: config.transaction,
    })
}
