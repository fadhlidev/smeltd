//! `parquet_output`: writes incoming records to an Apache Parquet file and
//! passes the records on unchanged.
//!
//! ```yaml
//! - id: save_parquet
//!   type: parquet_output
//!   file: out/events.parquet       # local path or remote URL (s3://, gs://, ...)
//!   compression: snappy            # snappy (default), zstd, gzip, lz4, uncompressed
//!   row_group_size: 1048576        # optional max rows per row group
//!   fields:                        # optional: select and rename columns
//!     - { name: id }
//!     - { name: user_name, key: name }
//! ```
//!
//! When `fields` is omitted, every incoming field is written with its Arrow
//! type. Local files are written atomically via a temporary file; remote stores
//! stream via multipart upload and commit on close.

mod exec;
#[cfg(test)]
mod tests;

use std::collections::HashSet;

use parquet::basic::Compression;
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use super::file_read;
use crate::pipeline::Node;
use crate::registry::{Category, NodeSpec};
use exec::Writer;

/// Default maximum rows per Parquet row group.
const DEFAULT_ROW_GROUP_SIZE: usize = 1_048_576;

/// Node type marker.
pub struct ParquetOutput;

/// Compression codec for Parquet data pages.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ParquetCompression {
    /// No compression.
    Uncompressed,
    /// Snappy compression (fast, widely supported default).
    #[default]
    Snappy,
    /// Zstandard compression (high ratio, fast decode).
    Zstd,
    /// Gzip compression.
    Gzip,
    /// LZ4 raw block compression.
    Lz4,
}

impl ParquetCompression {
    /// Converts to the `parquet` crate's compression codec enum.
    pub(super) fn into_parquet(self) -> Compression {
        match self {
            Self::Uncompressed => Compression::UNCOMPRESSED,
            Self::Snappy => Compression::SNAPPY,
            Self::Zstd => Compression::ZSTD(Default::default()),
            Self::Gzip => Compression::GZIP(Default::default()),
            Self::Lz4 => Compression::LZ4_RAW,
        }
    }
}

/// One column selection under `fields`.
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct OutField {
    /// Incoming field name.
    #[schemars(extend("x-smeltd-widget" = "field"))]
    pub name: String,
    /// Output Parquet column name. Defaults to `name`.
    #[serde(default)]
    pub key: Option<String>,
}

/// Config of [`ParquetOutput`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ParquetOutputConfig {
    /// Parquet file to write (`.parquet`). Relative names start at the
    /// definition's folder, else the project folder. Missing local folders are
    /// created.
    pub file: String,
    /// Login for remote files (`s3://`, `gs://`, `azblob://`, `ftp://`,
    /// `sftp://`): the name of a file in the project's `storages/` folder.
    /// Left out, the environment's default login is used.
    #[serde(default)]
    pub storage: Option<crate::vfs::StorageRef>,
    /// Compression codec for Parquet data pages (default `snappy`).
    #[serde(default)]
    pub compression: ParquetCompression,
    /// Maximum rows per Parquet row group (default `1048576`).
    #[serde(default)]
    pub row_group_size: Option<usize>,
    /// Columns to write, in order. Leave out to write every incoming field.
    #[serde(default)]
    pub fields: Option<Vec<OutField>>,
}

impl NodeSpec for ParquetOutput {
    const TYPE: &'static str = "parquet_output";
    const CATEGORY: Category = Category::Output;
    const ICON: &'static str = "file-spreadsheet";
    const SINGLE_COPY: bool = true;
    type Config = ParquetOutputConfig;
    const DESCRIPTION: &'static str = "Writes incoming records to an Apache Parquet file.";
    const EXAMPLE: &'static str = r#"- id: save_parquet
  type: parquet_output
  file: out/events.parquet       # local path or remote URL
  compression: snappy            # snappy, zstd, gzip, lz4, uncompressed
  fields:                        # optional: select and rename columns
    - { name: id }
    - { name: user_name, key: name }
"#;

    /// Validates the config; the output file is created when the node runs.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        Ok(Box::new(Writer::new(check(config)?)))
    }
}

/// Validated configuration passed to [`Writer`].
pub(super) struct Checked {
    /// Target file path or remote URL.
    pub file: String,
    /// Optional remote storage profile.
    pub storage: Option<crate::vfs::StorageRef>,
    /// Compression codec.
    pub compression: ParquetCompression,
    /// Maximum rows per row group.
    pub row_group_size: usize,
    /// Optional `(source_name, output_column_name)` projections.
    pub fields: Option<Vec<(String, String)>>,
}

/// Checks `config` before running.
///
/// # Errors
/// Invalid file name, zero `row_group_size`, or empty/duplicate `fields`.
fn check(config: ParquetOutputConfig) -> Result<Checked, Diagnostic> {
    file_read::check_file(&config.file)?;
    let row_group_size = match config.row_group_size {
        Some(0) => {
            return Err(Diagnostic::error("\"row_group_size\" must be at least 1.")
                .at_path(KeyPath::root().key("row_group_size")));
        }
        Some(n) => n,
        None => DEFAULT_ROW_GROUP_SIZE,
    };
    let fields = match config.fields {
        Some(list) => {
            if list.is_empty() {
                return Err(Diagnostic::error(
                    "\"fields\" needs at least one field, or leave it out to write every field.",
                )
                .at_path(KeyPath::root().key("fields")));
            }
            let mut seen_out = HashSet::with_capacity(list.len());
            let mut checked = Vec::with_capacity(list.len());
            for (i, f) in list.into_iter().enumerate() {
                let at = KeyPath::root().key("fields").index(i);
                if f.name.trim().is_empty() {
                    return Err(
                        Diagnostic::error("Field \"name\" can't be empty.").at_path(at.key("name"))
                    );
                }
                let out_name = match f.key {
                    Some(k) if k.trim().is_empty() => {
                        return Err(Diagnostic::error("Field \"key\" can't be empty.")
                            .at_path(at.key("key")));
                    }
                    Some(k) => k,
                    None => f.name.clone(),
                };
                if !seen_out.insert(out_name.clone()) {
                    return Err(Diagnostic::error(format!(
                        "Output column \"{out_name}\" is listed twice."
                    ))
                    .at_path(at.key("key")));
                }
                checked.push((f.name, out_name));
            }
            Some(checked)
        }
        None => None,
    };
    Ok(Checked {
        file: config.file,
        storage: config.storage,
        compression: config.compression,
        row_group_size,
        fields,
    })
}
