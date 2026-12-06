//! `mysql_bulk_loader`: bulk loads incoming records into a MySQL/MariaDB
//! table using high-throughput batched inserts, with `insert`, `truncate`,
//! `replace`, and `ignore` modes.
//!
//! ```yaml
//! - id: mysql_bulk
//!   type: mysql_bulk_loader
//!   connection: analytics
//!   table: events
//!   load_action: replace          # insert (default), truncate, replace, or ignore
//!   bulk_size: 10000
//! ```

mod exec;
#[cfg(test)]
mod tests;

use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use super::postgres::TableRef;
use super::postgres::fields::{FieldColumn, check_fields};
use super::table_output::{TableOutput, TableOutputConfig};
use crate::connections::ConnectionRef;
use crate::pipeline::Node;
use crate::registry::{Category, NodeSpec};
use exec::Loader;

/// Default rows per bulk insert batch.
const DEFAULT_BULK_SIZE: usize = 10_000;

/// Node type marker.
pub struct MysqlBulkLoader;

/// Bulk load action for [`MysqlBulkLoader`].
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum MysqlLoadAction {
    /// Standard bulk insert (default).
    #[default]
    Insert,
    /// Empty the target table inside the same transaction before bulk insert.
    Truncate,
    /// Replace duplicate-key rows (`REPLACE INTO`).
    Replace,
    /// Skip duplicate-key rows (`INSERT IGNORE INTO`).
    Ignore,
}

/// Config of [`MysqlBulkLoader`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct MysqlBulkLoaderConfig {
    /// Target database connection (`connections/<name>.yaml`).
    pub connection: ConnectionRef,
    /// Optional schema/database qualifying `table`.
    #[serde(default)]
    pub schema: Option<String>,
    /// Target table name.
    pub table: String,
    /// Load action (`insert`, `truncate`, `replace`, or `ignore`; default `insert`).
    #[serde(default)]
    pub load_action: MysqlLoadAction,
    /// Rows per bulk statement batch (default `10000`).
    #[serde(default = "default_bulk_size")]
    pub bulk_size: usize,
    /// Optional field-to-column mapping. Leave out to load every incoming field.
    #[serde(default)]
    pub fields: Option<Vec<FieldColumn>>,
}

/// Default `bulk_size`.
fn default_bulk_size() -> usize {
    DEFAULT_BULK_SIZE
}

impl NodeSpec for MysqlBulkLoader {
    const TYPE: &'static str = "mysql_bulk_loader";
    const CATEGORY: Category = Category::Output;
    const ICON: &'static str = "database-zap";
    const SINGLE_COPY: bool = true;
    type Config = MysqlBulkLoaderConfig;
    const DESCRIPTION: &'static str = "Bulk loads incoming records into MySQL/MariaDB with insert, truncate, replace, or ignore modes.";
    const EXAMPLE: &'static str = r#"- id: mysql_bulk
  type: mysql_bulk_loader
  connection: analytics
  table: events
  load_action: replace
  bulk_size: 10000
"#;

    /// Validates config; delegates `insert`/`truncate` to [`TableOutput`] and
    /// builds [`Loader`] for `replace`/`ignore`.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        if config.bulk_size == 0 {
            return Err(Diagnostic::error("\"bulk_size\" must be at least 1.")
                .at_path(KeyPath::root().key("bulk_size")));
        }
        TableRef::check(config.schema.as_deref(), &config.table)?;
        if let Some(ref fs) = config.fields {
            check_fields(fs, "fields", &[])?;
        }
        match config.load_action {
            MysqlLoadAction::Insert | MysqlLoadAction::Truncate => {
                TableOutput::build(TableOutputConfig {
                    connection: Some(config.connection),
                    host: None,
                    port: None,
                    database: None,
                    user: None,
                    password: None,
                    sslmode: None,
                    schema: config.schema,
                    table: config.table,
                    truncate: config.load_action == MysqlLoadAction::Truncate,
                    fields: config.fields,
                })
            }
            MysqlLoadAction::Replace | MysqlLoadAction::Ignore => {
                Ok(Box::new(Loader::new(Checked {
                    connection: config.connection,
                    schema: config.schema,
                    table: config.table,
                    replace: config.load_action == MysqlLoadAction::Replace,
                    bulk_size: config.bulk_size,
                    fields: config.fields,
                })))
            }
        }
    }
}

/// Validated configuration for `replace`/`ignore` bulk loading.
pub(super) struct Checked {
    /// Target database connection.
    pub connection: ConnectionRef,
    /// Optional schema.
    pub schema: Option<String>,
    /// Target table name.
    pub table: String,
    /// `true` for `REPLACE INTO`, `false` for `INSERT IGNORE INTO`.
    pub replace: bool,
    /// Rows per bulk statement.
    pub bulk_size: usize,
    /// Optional field-to-column mapping.
    pub fields: Option<Vec<FieldColumn>>,
}
