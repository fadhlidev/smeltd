//! `parquet_input`: reads records from Apache Parquet files, with optional
//! column projection, renaming, type casting, globbing, and remote VFS support.
//!
//! ```yaml
//! - id: events
//!   type: parquet_input
//!   file: in/events-*.parquet      # one file, or a glob pattern in its folder
//!   batch_size: 8192               # optional rows per Arrow batch
//!   file_name_field: source        # optional: path of the file each record came from
//!   fields:                        # optional: select/rename/cast columns
//!     - { name: id, type: integer }
//!     - { name: user_name, source: name }
//! ```
//!
//! When `fields` is omitted, every column of each Parquet file is emitted with
//! its native Arrow schema. When `fields` is given, only the referenced columns
//! are read from the Parquet file (projection pushdown), renamed to `name`, and
//! optionally cast to `type`.

mod exec;
#[cfg(test)]
mod tests;

use std::collections::HashSet;

use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath, ValueType};

use super::file_read;
use crate::pipeline::{BATCH_ROWS, Node};
use crate::registry::{Category, NodeSpec};
use exec::Reader;

/// Node type marker.
pub struct ParquetInput;

/// Config of [`ParquetInput`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ParquetInputConfig {
    /// Parquet file to read, or a pattern such as `in/*.parquet` for every
    /// matching file of a folder. Relative names start at the definition's
    /// folder, else the project folder. Supports remote stores (`s3://`,
    /// `gs://`, `azblob://`, `ftp://`, `sftp://`, `http://`) and zip entries
    /// (`in/archive.zip!*.parquet`).
    pub file: String,
    /// Login for remote files (`s3://`, `gs://`, `azblob://`, `ftp://`,
    /// `sftp://`, `http://`): the name of a file in the project's `storages/`
    /// folder. Left out, the environment's default login is used.
    #[serde(default)]
    pub storage: Option<crate::vfs::StorageRef>,
    /// Columns to read, in order. Leave out to read every column with its
    /// native schema.
    #[serde(default)]
    pub fields: Option<Vec<ParquetField>>,
    /// Number of records per output batch. Defaults to the engine batch size.
    #[serde(default)]
    pub batch_size: Option<usize>,
    /// Name of an extra text field holding the path of the file each record
    /// came from. Leave out for none.
    #[serde(default)]
    pub file_name_field: Option<String>,
}

/// One column mapping under `fields`.
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ParquetField {
    /// Output field name.
    pub name: String,
    /// Source column name in the Parquet file. Defaults to `name`.
    #[serde(default)]
    pub source: Option<String>,
    /// Optional logical type to cast the column to. Leave out to keep the
    /// Parquet column's native type.
    #[serde(rename = "type", default)]
    pub value_type: Option<ValueType>,
    /// Scale (digits after the decimal point) when `type` is `big_number`.
    #[serde(default)]
    pub scale: Option<i8>,
}

impl NodeSpec for ParquetInput {
    const TYPE: &'static str = "parquet_input";
    const CATEGORY: Category = Category::Input;
    const ICON: &'static str = "file-spreadsheet";
    type Config = ParquetInputConfig;
    const DESCRIPTION: &'static str = "Reads records from Apache Parquet files.";
    const EXAMPLE: &'static str = r#"- id: events
  type: parquet_input
  file: in/events-*.parquet      # one file, or a pattern in its folder
  file_name_field: source        # optional: which file each record is from
  fields:                        # optional: select, rename, or cast columns
    - { name: id, type: integer }
    - { name: user_name, source: name }
"#;

    /// Validates the config; files are opened only when the node runs.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        Ok(Box::new(Reader::new(check(config)?)))
    }
}

/// Validated configuration passed to [`Reader`].
pub(super) struct Checked {
    /// File path or glob pattern.
    pub file: String,
    /// Optional remote storage profile.
    pub storage: Option<crate::vfs::StorageRef>,
    /// Optional column selection / rename / cast mappings.
    pub fields: Option<Vec<CheckedField>>,
    /// Records per batch.
    pub batch_size: usize,
    /// Optional source file name column.
    pub file_name_field: Option<String>,
}

/// Validated column mapping.
pub(super) struct CheckedField {
    /// Output field name.
    pub name: String,
    /// Parquet source column name.
    pub source: String,
    /// Optional target logical type.
    pub value_type: Option<ValueType>,
    /// Optional decimal scale for `big_number`.
    pub scale: Option<i8>,
}

/// Checks `config` before running.
///
/// # Errors
/// Invalid file/pattern, zero `batch_size`, empty or duplicate `fields`,
/// or a `file_name_field` that collides with a selected field.
fn check(config: ParquetInputConfig) -> Result<Checked, Diagnostic> {
    file_read::check_file(&config.file)?;
    let batch_size = match config.batch_size {
        Some(0) => {
            return Err(Diagnostic::error("\"batch_size\" must be at least 1.")
                .at_path(KeyPath::root().key("batch_size")));
        }
        Some(n) => n,
        None => BATCH_ROWS,
    };
    let fields = match config.fields {
        Some(list) => {
            if list.is_empty() {
                return Err(Diagnostic::error(
                    "\"fields\" needs at least one field, or leave it out to read every column.",
                )
                .at_path(KeyPath::root().key("fields")));
            }
            let mut seen = HashSet::with_capacity(list.len());
            let mut checked = Vec::with_capacity(list.len());
            for (i, f) in list.into_iter().enumerate() {
                let at = KeyPath::root().key("fields").index(i);
                if f.name.trim().is_empty() {
                    return Err(
                        Diagnostic::error("Field \"name\" can't be empty.").at_path(at.key("name"))
                    );
                }
                if !seen.insert(f.name.clone()) {
                    return Err(Diagnostic::error(format!(
                        "Field \"{}\" is listed twice.",
                        f.name
                    ))
                    .at_path(at.key("name")));
                }
                let source = match f.source {
                    Some(s) if s.trim().is_empty() => {
                        return Err(Diagnostic::error("Field \"source\" can't be empty.")
                            .at_path(at.key("source")));
                    }
                    Some(s) => s,
                    None => f.name.clone(),
                };
                if let Some(scale) = f.scale
                    && f.value_type != Some(ValueType::BigNumber)
                {
                    return Err(Diagnostic::error(
                        "\"scale\" only applies when \"type\" is \"big_number\".",
                    )
                    .with_detail(format!("scale {scale}"))
                    .at_path(at.key("scale")));
                }
                checked.push(CheckedField {
                    name: f.name,
                    source,
                    value_type: f.value_type,
                    scale: f.scale,
                });
            }
            Some(checked)
        }
        None => None,
    };
    if let Some(ref name) = config.file_name_field {
        let names = fields.iter().flatten().map(|f| f.name.as_str());
        file_read::check_name_field(name, names)?;
    }
    Ok(Checked {
        file: config.file,
        storage: config.storage,
        fields,
        batch_size,
        file_name_field: config.file_name_field,
    })
}
