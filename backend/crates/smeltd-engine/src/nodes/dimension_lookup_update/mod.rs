//! `dimension_lookup_update`: maintains a Slowly Changing Dimension (SCD Type 1
//! and Type 2) table in a database, or performs point-in-time lookups.
//!
//! ```yaml
//! - id: dim_customer
//!   type: dimension_lookup_update
//!   connection: dwh
//!   table: dim_customers
//!   keys:
//!     - { name: customer_id }
//!   technical_key: customer_key
//!   version_field: version        # default "version"
//!   date_from_field: date_from    # default "date_from"
//!   date_to_field: date_to        # default "date_to"
//!   stream_date_field: as_of      # optional; default current UTC timestamp
//!   fields:
//!     - { name: city, update: insert }         # SCD Type 2 (new version)
//!     - { name: email, update: update }        # SCD Type 1 (current version)
//!     - { name: country, update: punch_through } # SCD Type 1 (all versions)
//! ```

mod exec;
#[cfg(test)]
mod tests;

use std::collections::HashSet;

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

/// Node type marker.
pub struct DimensionLookupUpdate;

/// SCD update policy for one tracked dimension attribute.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum DimUpdate {
    /// SCD Type 2: close the current version and insert a new version.
    #[default]
    Insert,
    /// SCD Type 1: overwrite the attribute on the current version in place.
    Update,
    /// SCD Type 1 (punch through): overwrite the attribute on every version of the key.
    PunchThrough,
}

/// One tracked dimension attribute.
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct DimensionField {
    /// Incoming stream field name.
    #[schemars(extend("x-smeltd-widget" = "field"))]
    pub name: String,
    /// Target column in the dimension table (defaults to `name`).
    #[serde(default)]
    pub column: Option<String>,
    /// SCD update policy (`insert`, `update`, or `punch_through`).
    #[serde(default)]
    pub update: DimUpdate,
}

impl DimensionField {
    /// Table column name for this field.
    pub(super) fn column(&self) -> &str {
        self.column.as_deref().unwrap_or(&self.name)
    }
}

/// Config of [`DimensionLookupUpdate`]. Its `Debug` hides the password.
#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct DimensionLookupUpdateConfig {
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
    /// Target dimension table name.
    pub table: String,
    /// Natural business key field(s).
    pub keys: Vec<FieldColumn>,
    /// Surrogate technical key column in `table`.
    pub technical_key: String,
    /// Output field name added to records (defaults to `technical_key`).
    #[serde(default)]
    pub technical_key_field: Option<String>,
    /// Version number column in `table` (default `"version"`).
    #[serde(default = "default_version")]
    pub version_field: String,
    /// Validity start date/timestamp column in `table` (default `"date_from"`).
    #[serde(default = "default_date_from")]
    pub date_from_field: String,
    /// Validity end date/timestamp column in `table` (default `"date_to"`).
    #[serde(default = "default_date_to")]
    pub date_to_field: String,
    /// Optional incoming date/timestamp field supplying the effective date
    /// (defaults to the current UTC timestamp).
    #[serde(default)]
    #[schemars(extend("x-smeltd-widget" = "field"))]
    pub stream_date_field: Option<String>,
    /// Minimum year used as `date_from` on version 1 (default `1900`).
    #[serde(default = "default_min_year")]
    pub min_year: i32,
    /// Maximum year used as `date_to` on active versions (default `2199`).
    #[serde(default = "default_max_year")]
    pub max_year: i32,
    /// Tracked dimension attributes and their SCD update policy.
    #[serde(default)]
    pub fields: Vec<DimensionField>,
    /// Maintain SCD versions when `true` (default `true`); `false` performs
    /// point-in-time lookups without writing.
    #[serde(default = "yes")]
    pub update: bool,
    /// Wrap writes in a single transaction (default `true`).
    #[serde(default = "yes")]
    pub transaction: bool,
}

/// Default `true`.
fn yes() -> bool {
    true
}

/// Default `version_field`.
fn default_version() -> String {
    "version".to_owned()
}

/// Default `date_from_field`.
fn default_date_from() -> String {
    "date_from".to_owned()
}

/// Default `date_to_field`.
fn default_date_to() -> String {
    "date_to".to_owned()
}

/// Default `min_year`.
fn default_min_year() -> i32 {
    1900
}

/// Default `max_year`.
fn default_max_year() -> i32 {
    2199
}

impl std::fmt::Debug for DimensionLookupUpdateConfig {
    /// Prints every field except `password`.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DimensionLookupUpdateConfig")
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
            .field("version_field", &self.version_field)
            .field("date_from_field", &self.date_from_field)
            .field("date_to_field", &self.date_to_field)
            .field("stream_date_field", &self.stream_date_field)
            .field("min_year", &self.min_year)
            .field("max_year", &self.max_year)
            .field("fields", &self.fields)
            .field("update", &self.update)
            .field("transaction", &self.transaction)
            .finish()
    }
}

impl NodeSpec for DimensionLookupUpdate {
    const TYPE: &'static str = "dimension_lookup_update";
    const CATEGORY: Category = Category::Lookup;
    const ICON: &'static str = "history";
    const SINGLE_COPY: bool = true;
    type Config = DimensionLookupUpdateConfig;
    const DESCRIPTION: &'static str = "Maintains a Slowly Changing Dimension (SCD Type 1 / Type 2) table or performs point-in-time lookups.";
    const EXAMPLE: &'static str = r#"- id: dim_customer
  type: dimension_lookup_update
  connection: dwh
  table: dim_customers
  keys:
    - { name: customer_id }
  technical_key: customer_key
  fields:
    - { name: city, update: insert }
    - { name: email, update: update }
"#;

    /// Validates connection, table, keys, SCD columns, and tracked fields.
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
    /// Natural business keys.
    pub keys: Vec<FieldColumn>,
    /// Surrogate technical key column.
    pub technical_key: String,
    /// Output field name for the technical key.
    pub technical_key_field: String,
    /// Version column name.
    pub version_field: String,
    /// Start validity column name.
    pub date_from_field: String,
    /// End validity column name.
    pub date_to_field: String,
    /// Optional incoming effective date field.
    pub stream_date_field: Option<String>,
    /// Minimum validity timestamp string (`min_year-01-01 00:00:00`).
    pub min_date: String,
    /// Maximum validity timestamp string (`max_year-12-31 23:59:59`).
    pub max_date: String,
    /// Tracked dimension attributes.
    pub fields: Vec<DimensionField>,
    /// Whether to write SCD updates (`false` = lookup only).
    pub update: bool,
    /// Wrap in a single transaction.
    pub transaction: bool,
}

/// Validates `config`.
///
/// # Errors
/// Invalid connection, blank table/keys/SCD columns, `min_year >= max_year`,
/// or duplicate field/column names.
fn check(config: DimensionLookupUpdateConfig) -> Result<Checked, Diagnostic> {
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
    if config.keys.is_empty() {
        return Err(Diagnostic::error("\"keys\" needs at least one key field.")
            .at_path(KeyPath::root().key("keys")));
    }
    not_blank("technical_key", &config.technical_key)?;
    let technical_key_field = match config.technical_key_field {
        Some(f) => {
            not_blank("technical_key_field", &f)?;
            f
        }
        None => config.technical_key.clone(),
    };
    not_blank("version_field", &config.version_field)?;
    not_blank("date_from_field", &config.date_from_field)?;
    not_blank("date_to_field", &config.date_to_field)?;
    if let Some(ref s) = config.stream_date_field {
        not_blank("stream_date_field", s)?;
    }
    if config.min_year >= config.max_year {
        return Err(
            Diagnostic::error("\"min_year\" must be less than \"max_year\".")
                .at_path(KeyPath::root().key("min_year")),
        );
    }
    let mut seen_cols = HashSet::with_capacity(config.fields.len());
    for (i, f) in config.fields.iter().enumerate() {
        let at = KeyPath::root().key("fields").index(i);
        if f.name.trim().is_empty() {
            return Err(Diagnostic::error("Field \"name\" can't be empty.").at_path(at.key("name")));
        }
        let col = f.column();
        if col.trim().is_empty() {
            return Err(
                Diagnostic::error("Field \"column\" can't be empty.").at_path(at.key("column"))
            );
        }
        if !seen_cols.insert(col.to_owned()) {
            return Err(
                Diagnostic::error(format!("Dimension column \"{col}\" is listed twice."))
                    .at_path(at.key("column")),
            );
        }
    }

    Ok(Checked {
        source,
        schema: config.schema,
        table: config.table,
        keys: config.keys,
        technical_key: config.technical_key,
        technical_key_field,
        version_field: config.version_field,
        date_from_field: config.date_from_field,
        date_to_field: config.date_to_field,
        stream_date_field: config.stream_date_field,
        min_date: format!("{:04}-01-01 00:00:00", config.min_year),
        max_date: format!("{:04}-12-31 23:59:59", config.max_year),
        fields: config.fields,
        update: config.update,
        transaction: config.transaction,
    })
}
