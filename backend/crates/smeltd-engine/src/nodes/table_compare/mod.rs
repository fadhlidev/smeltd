//! `table_compare`: compares two database tables with matching layouts by key
//! columns and reports row counts and differences.
//!
//! ```yaml
//! - id: compare_orders
//!   type: table_compare
//!   reference_connection: shop
//!   reference_table: orders_expected
//!   compare_table: orders_actual
//!   key_fields: [id]
//!   exclude_fields: [updated_at]
//! ```
//!
//! Works as a source (comparing the tables configured directly) or as a
//! transform (comparing tables named per incoming record via
//! `reference_table_field` / `compare_table_field` or fixed config names) and
//! appends summary count fields to each emitted record.

mod exec;
#[cfg(test)]
mod tests;

use std::collections::HashSet;

use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use super::keys::check_names;
use super::postgres::not_blank;
use crate::connections::ConnectionRef;
use crate::pipeline::Node;
use crate::registry::{Category, NodeSpec};
use exec::Comparer;

/// Node type marker.
pub struct TableCompare;

/// Config of [`TableCompare`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct TableCompareConfig {
    /// Reference database connection (`connections/<name>.yaml`).
    pub reference_connection: ConnectionRef,
    /// Comparison database connection. Defaults to `reference_connection`.
    #[serde(default)]
    pub compare_connection: Option<ConnectionRef>,
    /// Optional schema qualifying `reference_table`.
    #[serde(default)]
    pub reference_schema: Option<String>,
    /// Fixed reference table name (give this or `reference_table_field`).
    #[serde(default)]
    pub reference_table: Option<String>,
    /// Incoming text field carrying the reference table name per record.
    #[serde(default)]
    #[schemars(extend("x-smeltd-widget" = "field"))]
    pub reference_table_field: Option<String>,
    /// Optional schema qualifying `compare_table`.
    #[serde(default)]
    pub compare_schema: Option<String>,
    /// Fixed comparison table name (give this or `compare_table_field`).
    #[serde(default)]
    pub compare_table: Option<String>,
    /// Incoming text field carrying the comparison table name per record.
    #[serde(default)]
    #[schemars(extend("x-smeltd-widget" = "field"))]
    pub compare_table_field: Option<String>,
    /// Key column(s) identifying matching rows between both tables.
    pub key_fields: Vec<String>,
    /// Optional columns excluded from value comparison.
    #[serde(default)]
    pub exclude_fields: Vec<String>,
    /// Output field for total differences (default `"nr_errors"`).
    #[serde(default = "default_nr_errors")]
    pub nr_errors_field: String,
    /// Output field for reference table row count (default `"nr_records_reference"`).
    #[serde(default = "default_nr_ref")]
    pub nr_records_reference_field: String,
    /// Output field for comparison table row count (default `"nr_records_compare"`).
    #[serde(default = "default_nr_cmp")]
    pub nr_records_compare_field: String,
    /// Output field for rows present only in reference (default `"nr_records_only_in_reference"`).
    #[serde(default = "default_nr_left")]
    pub nr_records_only_in_reference_field: String,
    /// Output field for rows present only in comparison (default `"nr_records_only_in_compare"`).
    #[serde(default = "default_nr_right")]
    pub nr_records_only_in_compare_field: String,
    /// Output field for rows present in both with different values (default `"nr_records_different"`).
    #[serde(default = "default_nr_diff")]
    pub nr_records_different_field: String,
}

/// Default `nr_errors_field`.
fn default_nr_errors() -> String {
    "nr_errors".to_owned()
}

/// Default `nr_records_reference_field`.
fn default_nr_ref() -> String {
    "nr_records_reference".to_owned()
}

/// Default `nr_records_compare_field`.
fn default_nr_cmp() -> String {
    "nr_records_compare".to_owned()
}

/// Default `nr_records_only_in_reference_field`.
fn default_nr_left() -> String {
    "nr_records_only_in_reference".to_owned()
}

/// Default `nr_records_only_in_compare_field`.
fn default_nr_right() -> String {
    "nr_records_only_in_compare".to_owned()
}

/// Default `nr_records_different_field`.
fn default_nr_diff() -> String {
    "nr_records_different".to_owned()
}

impl NodeSpec for TableCompare {
    const TYPE: &'static str = "table_compare";
    const CATEGORY: Category = Category::Utility;
    const ICON: &'static str = "diff";
    const SINGLE_COPY: bool = true;
    type Config = TableCompareConfig;
    const DESCRIPTION: &'static str =
        "Compares two database tables by key columns and emits row and difference counts.";
    const EXAMPLE: &'static str = r#"- id: compare_orders
  type: table_compare
  reference_connection: shop
  reference_table: orders_expected
  compare_table: orders_actual
  key_fields: [id]
"#;

    /// Validates table specs, key columns, and output field names.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        Ok(Box::new(Comparer::new(check(config)?)))
    }
}

/// Where a table name comes from.
pub(super) enum TableName {
    /// Fixed table name from config.
    Fixed(String),
    /// Dynamic table name read from an incoming field.
    Field(String),
}

/// Output summary column names.
pub(super) struct OutputFields {
    /// Total differences (`only_left + only_right + diff`).
    pub nr_errors: String,
    /// Total rows in reference table.
    pub nr_ref: String,
    /// Total rows in comparison table.
    pub nr_cmp: String,
    /// Rows only in reference table.
    pub nr_left: String,
    /// Rows only in comparison table.
    pub nr_right: String,
    /// Rows matching by key with differing values.
    pub nr_diff: String,
}

/// Validated configuration passed to [`Comparer`].
pub(super) struct Checked {
    /// Reference database connection.
    pub reference_connection: ConnectionRef,
    /// Comparison database connection.
    pub compare_connection: ConnectionRef,
    /// Optional reference schema.
    pub reference_schema: Option<String>,
    /// Reference table source.
    pub reference_table: TableName,
    /// Optional comparison schema.
    pub compare_schema: Option<String>,
    /// Comparison table source.
    pub compare_table: TableName,
    /// Key columns for matching rows.
    pub key_fields: Vec<String>,
    /// Columns excluded from value comparison.
    pub exclude_fields: HashSet<String>,
    /// Summary output column names.
    pub out: OutputFields,
}

/// Validates `config`.
///
/// # Errors
/// Missing/ambiguous table specs, empty `key_fields`, blank or duplicate output names.
fn check(config: TableCompareConfig) -> Result<Checked, Diagnostic> {
    let reference_table = check_table_source(
        config.reference_table,
        config.reference_table_field,
        "reference_table",
        "reference_table_field",
    )?;
    let compare_table = check_table_source(
        config.compare_table,
        config.compare_table_field,
        "compare_table",
        "compare_table_field",
    )?;
    if config.key_fields.is_empty() {
        return Err(
            Diagnostic::error("\"key_fields\" needs at least one key column.")
                .at_path(KeyPath::root().key("key_fields")),
        );
    }
    check_names(&config.key_fields, &KeyPath::root().key("key_fields"))?;
    if !config.exclude_fields.is_empty() {
        check_names(
            &config.exclude_fields,
            &KeyPath::root().key("exclude_fields"),
        )?;
    }

    let out_names = [
        ("nr_errors_field", &config.nr_errors_field),
        (
            "nr_records_reference_field",
            &config.nr_records_reference_field,
        ),
        ("nr_records_compare_field", &config.nr_records_compare_field),
        (
            "nr_records_only_in_reference_field",
            &config.nr_records_only_in_reference_field,
        ),
        (
            "nr_records_only_in_compare_field",
            &config.nr_records_only_in_compare_field,
        ),
        (
            "nr_records_different_field",
            &config.nr_records_different_field,
        ),
    ];
    let mut seen = HashSet::with_capacity(out_names.len());
    for (k, v) in out_names {
        not_blank(k, v)?;
        if !seen.insert(v.as_str()) {
            return Err(
                Diagnostic::error(format!("Output field \"{v}\" is listed twice."))
                    .at_path(KeyPath::root().key(k)),
            );
        }
    }

    let compare_connection = config
        .compare_connection
        .unwrap_or_else(|| config.reference_connection.clone());

    Ok(Checked {
        reference_connection: config.reference_connection,
        compare_connection,
        reference_schema: config.reference_schema,
        reference_table,
        compare_schema: config.compare_schema,
        compare_table,
        key_fields: config.key_fields,
        exclude_fields: config.exclude_fields.into_iter().collect(),
        out: OutputFields {
            nr_errors: config.nr_errors_field,
            nr_ref: config.nr_records_reference_field,
            nr_cmp: config.nr_records_compare_field,
            nr_left: config.nr_records_only_in_reference_field,
            nr_right: config.nr_records_only_in_compare_field,
            nr_diff: config.nr_records_different_field,
        },
    })
}

/// Checks that exactly one of `fixed` or `field` is given and non-blank.
fn check_table_source(
    fixed: Option<String>,
    field: Option<String>,
    fixed_key: &str,
    field_key: &str,
) -> Result<TableName, Diagnostic> {
    match (fixed, field) {
        (Some(_), Some(_)) => Err(Diagnostic::error(format!(
            "Give \"{fixed_key}\" or \"{field_key}\", not both."
        ))
        .at_path(KeyPath::root().key(field_key))),
        (None, None) => Err(Diagnostic::error(format!(
            "Give either \"{fixed_key}\" or \"{field_key}\"."
        ))
        .at_path(KeyPath::root().key(fixed_key))),
        (Some(t), None) => {
            not_blank(fixed_key, &t)?;
            Ok(TableName::Fixed(t))
        }
        (None, Some(f)) => {
            not_blank(field_key, &f)?;
            Ok(TableName::Field(f))
        }
    }
}
