//! `synchronize_after_merge`: applies INSERT, UPDATE, or DELETE per record
//! against a database table based on an operation flag field (such as the
//! `flag` field emitted by `merge_records_diff`).
//!
//! ```yaml
//! - id: sync_customers
//!   type: synchronize_after_merge
//!   connection: shop
//!   table: customers
//!   operation_field: flag         # default "flag"
//!   insert_value: new             # default "new"
//!   update_value: changed         # default "changed"
//!   delete_value: deleted         # default "deleted"
//!   ignore_value: identical       # optional, default "identical"
//!   keys:
//!     - { name: id }
//!   fields:                       # optional; default: every other incoming field
//!     - { name: name }
//!     - { name: city }
//!   transaction: true             # default true: commit at end, rollback on failure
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
use exec::Synchronizer;

/// Node type marker.
pub struct SynchronizeAfterMerge;

/// Config of [`SynchronizeAfterMerge`]. Its `Debug` hides the password.
#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SynchronizeAfterMergeConfig {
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
    /// Target table name.
    pub table: String,
    /// Incoming text field carrying the operation flag (default `"flag"`).
    #[serde(default = "default_op_field")]
    #[schemars(extend("x-smeltd-widget" = "field"))]
    pub operation_field: String,
    /// Flag value triggering INSERT (default `"new"`).
    #[serde(default = "default_insert")]
    pub insert_value: String,
    /// Flag value triggering UPDATE (default `"changed"`).
    #[serde(default = "default_update")]
    pub update_value: String,
    /// Flag value triggering DELETE (default `"deleted"`).
    #[serde(default = "default_delete")]
    pub delete_value: String,
    /// Optional flag value ignored without touching the database (default `"identical"`).
    #[serde(default = "default_ignore")]
    pub ignore_value: Option<String>,
    /// Key fields matching rows for UPDATE/DELETE (also written on INSERT).
    pub keys: Vec<FieldColumn>,
    /// Non-key fields written on INSERT and UPDATE; defaults to every incoming
    /// field except `keys` and `operation_field`.
    #[serde(default)]
    pub fields: Option<Vec<FieldColumn>>,
    /// Run all changes in one transaction (default `true`).
    #[serde(default = "yes")]
    pub transaction: bool,
}

/// Default `operation_field`.
fn default_op_field() -> String {
    "flag".to_owned()
}

/// Default `insert_value`.
fn default_insert() -> String {
    "new".to_owned()
}

/// Default `update_value`.
fn default_update() -> String {
    "changed".to_owned()
}

/// Default `delete_value`.
fn default_delete() -> String {
    "deleted".to_owned()
}

/// Default `ignore_value`.
fn default_ignore() -> Option<String> {
    Some("identical".to_owned())
}

/// Default `true`.
fn yes() -> bool {
    true
}

impl std::fmt::Debug for SynchronizeAfterMergeConfig {
    /// Masks `password`.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SynchronizeAfterMergeConfig")
            .field("connection", &self.connection)
            .field("host", &self.host)
            .field("port", &self.port)
            .field("database", &self.database)
            .field("user", &self.user)
            .field("password", &self.password.as_ref().map(|_| "***"))
            .field("sslmode", &self.sslmode)
            .field("schema", &self.schema)
            .field("table", &self.table)
            .field("operation_field", &self.operation_field)
            .field("insert_value", &self.insert_value)
            .field("update_value", &self.update_value)
            .field("delete_value", &self.delete_value)
            .field("ignore_value", &self.ignore_value)
            .field("keys", &self.keys)
            .field("fields", &self.fields)
            .field("transaction", &self.transaction)
            .finish()
    }
}

impl NodeSpec for SynchronizeAfterMerge {
    const TYPE: &'static str = "synchronize_after_merge";
    const CATEGORY: Category = Category::Output;
    const ICON: &'static str = "refresh-cw";
    type Config = SynchronizeAfterMergeConfig;
    const DESCRIPTION: &'static str = "Applies INSERT, UPDATE, or DELETE per record against a database table based on an operation flag field, in one transaction.";
    const EXAMPLE: &'static str = r#"- id: sync_customers
  type: synchronize_after_merge
  connection: shop
  table: customers
  operation_field: flag
  keys:
    - { name: id }
  fields:
    - { name: name }
"#;
    // Record order matters when the same key is modified several times.
    const SINGLE_COPY: bool = true;

    /// Validates connection/login keys, table, flag values, keys, and fields.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        Ok(Box::new(Synchronizer::new(check(config)?)))
    }
}

/// Checked config of [`SynchronizeAfterMerge`].
struct Checked {
    /// Where to connect.
    source: Source,
    /// Optional raw schema name.
    schema: Option<String>,
    /// Raw table name.
    table_name: String,
    /// Quoted PG table reference.
    table: TableRef,
    /// Operation flag field name.
    operation_field: String,
    /// Value meaning INSERT.
    insert_value: String,
    /// Value meaning UPDATE.
    update_value: String,
    /// Value meaning DELETE.
    delete_value: String,
    /// Optional value meaning no-op.
    ignore_value: Option<String>,
    /// Key columns.
    keys: Vec<FieldColumn>,
    /// Explicit non-key value columns, or `None` for all other fields.
    fields: Option<Vec<FieldColumn>>,
    /// Wrap in one transaction.
    transaction: bool,
}

/// Validates config.
fn check(c: SynchronizeAfterMergeConfig) -> Result<Checked, Diagnostic> {
    let login = LoginKeys {
        host: c.host.as_deref(),
        port: c.port,
        database: c.database.as_deref(),
        user: c.user.as_deref(),
        password: c.password.as_deref(),
        sslmode: c.sslmode,
    };
    let source = Source::check(c.connection, login)?;
    let table = TableRef::check(c.schema.as_deref(), &c.table)?;
    not_blank("operation_field", &c.operation_field)?;
    not_blank("insert_value", &c.insert_value)?;
    not_blank("update_value", &c.update_value)?;
    not_blank("delete_value", &c.delete_value)?;
    let mut flags = vec![
        ("insert_value", c.insert_value.as_str()),
        ("update_value", c.update_value.as_str()),
        ("delete_value", c.delete_value.as_str()),
    ];
    if let Some(ref ig) = c.ignore_value {
        not_blank("ignore_value", ig)?;
        flags.push(("ignore_value", ig.as_str()));
    }
    for (i, (key, val)) in flags.iter().enumerate() {
        if flags[..i].iter().any(|(_, v)| v == val) {
            return Err(Diagnostic::error(format!(
                "\"{val}\" is used for two operations. Give each operation a distinct value."
            ))
            .at_path(KeyPath::root().key(*key)));
        }
    }
    if c.keys.is_empty() {
        return Err(
            Diagnostic::error("\"keys\" lists no field.").at_path(KeyPath::root().key("keys"))
        );
    }
    check_fields(&c.keys, "keys", &[])?;
    if let Some(ref fields) = c.fields {
        check_fields(fields, "fields", &c.keys)?;
    }
    Ok(Checked {
        source,
        schema: c.schema,
        table_name: c.table,
        table,
        operation_field: c.operation_field,
        insert_value: c.insert_value,
        update_value: c.update_value,
        delete_value: c.delete_value,
        ignore_value: c.ignore_value,
        keys: c.keys,
        fields: c.fields,
        transaction: c.transaction,
    })
}
