//! `excel_output`: writes incoming records to a sheet of an xlsx workbook
//! and passes the records on.
//!
//! ```yaml
//! - id: save
//!   type: excel_output
//!   file: out/sales.xlsx          # relative to the definition
//!   sheet: Sales                  # default: Sheet1
//!   header: true                  # first row holds the field names
//!   append: false                 # add records under the rows already there
//!   date_format: yyyy-mm-dd                 # how date cells show
//!   timestamp_format: yyyy-mm-dd hh:mm:ss   # how timestamp cells show
//!   compression_level: 3          # 1 (fastest) to 9 (smallest file)
//!   fields:                       # optional: which fields, in which order
//!     - { name: id }
//!     - { name: total, key: Amount }
//!     - { name: day, format: { mask: "%d/%m/%Y" } }
//! ```
//!
//! Each record becomes one row, its fields one cell each from column A.
//! Numbers become number cells, booleans boolean cells, dates and
//! timestamps date cells shown with `date_format` / `timestamp_format`
//! (Excel number formats; timestamps are written in UTC), and everything
//! else text (binary values as hex). A field with a `format` is written as
//! text with that mask. Missing values leave the cell empty. Excel keeps
//! every number as a 64-bit float, so integers beyond 2^53 and big numbers
//! lose digits; NaN and infinity are written as the text `NAN`, `INF` and
//! `-INF`.
//!
//! An xlsx file is a zip archive. `compression_level` trades saving time
//! for file size: the default 3 saves about 1.5x faster than 6 for a file
//! only a few percent bigger; 1 is faster still but the file grows by
//! more than half.
//!
//! The workbook is built in memory and the file appears only when the
//! node finishes. With `append`, the existing workbook is read first and
//! the records go under the last used row of `sheet` (no header when the
//! sheet already holds rows; a missing file or sheet starts fresh). The
//! workbook is then written anew: cell values of every sheet are kept, but
//! formatting, formulas (their last results stay), charts and other
//! objects are not. A sheet holds at most 1,048,576 rows and 16,384
//! columns; going past that fails the node. The node runs as a single
//! copy, so records keep their order.

mod book;
mod cells;
#[cfg(test)]
mod tests;
mod write;

use rust_xlsxwriter::Worksheet;
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use super::file_write::{self, Pick};
use crate::pipeline::Node;
use crate::registry::{Category, NodeSpec};
use crate::types::Format;
use write::Writer;

/// Columns a sheet holds.
pub(crate) const MAX_COLUMNS: usize = 16_384;

/// Rows a sheet holds.
pub(crate) const MAX_ROWS: u32 = 1_048_576;

/// Node type marker.
pub struct ExcelOutput;

/// Config of [`ExcelOutput`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ExcelOutputConfig {
    /// Workbook to write (`.xlsx`). Relative names start at the
    /// definition's folder, else the project folder. Missing folders are
    /// created.
    pub file: String,
    /// Login for remote files (`s3://`, `gs://`, `azblob://`, `ftp://`,
    /// `sftp://`, `http://`): the name of a file in the project's `storages/` folder.
    /// Left out, the environment's default login is used.
    #[serde(default)]
    pub storage: Option<crate::vfs::StorageRef>,
    /// Sheet the records go to.
    #[serde(default = "sheet1")]
    pub sheet: String,
    /// Write the field names as the first row.
    #[serde(default = "yes")]
    pub header: bool,
    /// Add the records under the rows already in the sheet, keeping the
    /// other sheets' values.
    #[serde(default)]
    pub append: bool,
    /// Excel number format of date cells.
    #[serde(default = "date_format")]
    pub date_format: String,
    /// Excel number format of timestamp cells.
    #[serde(default = "timestamp_format")]
    pub timestamp_format: String,
    /// Zip compression of the file, 1 (fastest) to 9 (smallest).
    #[serde(default = "compression_level")]
    pub compression_level: u8,
    /// Fields to write, in order. Leave out for every incoming field.
    #[serde(default)]
    pub fields: Option<Vec<OutField>>,
}

/// One field of `fields`.
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct OutField {
    /// Incoming field name.
    #[schemars(extend("x-smeltd-widget" = "field"))]
    pub name: String,
    /// Column title it is written under. Defaults to `name`.
    #[serde(default)]
    pub key: Option<String>,
    /// Write a number or date as text with this format.
    #[serde(default)]
    pub format: Option<Format>,
}

/// Default sheet name.
fn sheet1() -> String {
    "Sheet1".to_owned()
}

/// Default for `header`.
fn yes() -> bool {
    true
}

/// Default number format of date cells.
fn date_format() -> String {
    "yyyy-mm-dd".to_owned()
}

/// Default zip compression: near the smallest file at a much faster save.
fn compression_level() -> u8 {
    3
}

/// Default number format of timestamp cells.
fn timestamp_format() -> String {
    "yyyy-mm-dd hh:mm:ss".to_owned()
}

impl NodeSpec for ExcelOutput {
    const TYPE: &'static str = "excel_output";
    const CATEGORY: Category = Category::Output;
    const ICON: &'static str = "file-spreadsheet";
    type Config = ExcelOutputConfig;
    const DESCRIPTION: &'static str =
        "Writes incoming records to a sheet of an xlsx workbook and passes the records on.";
    const EXAMPLE: &'static str = r#"- id: save
  type: excel_output
  file: out/sales.xlsx          # relative to the definition
  sheet: Sales                  # default: Sheet1
  header: true                  # first row holds the field names
  append: false                 # add records under the rows already there
  date_format: yyyy-mm-dd                 # how date cells show
  timestamp_format: yyyy-mm-dd hh:mm:ss   # how timestamp cells show
  compression_level: 3          # 1 (fastest) to 9 (smallest file)
  fields:                       # optional: which fields, in which order
    - { name: id }
    - { name: total, key: Amount }
    - { name: day, format: { mask: "%d/%m/%Y" } }
"#;
    /// One workbook, written in arrival order.
    const SINGLE_COPY: bool = true;

    /// Checks the config; the file is opened only when the node runs.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        Ok(Box::new(Writer::new(check(config)?)))
    }
}

/// The checked config.
pub(crate) struct Checked {
    /// File as written in the config.
    file: String,
    /// See [`ExcelOutputConfig::storage`].
    storage: Option<crate::vfs::StorageRef>,
    /// Sheet the records go to.
    sheet: String,
    /// See [`ExcelOutputConfig::header`].
    header: bool,
    /// See [`ExcelOutputConfig::append`].
    append: bool,
    /// See [`ExcelOutputConfig::date_format`].
    date_format: String,
    /// See [`ExcelOutputConfig::timestamp_format`].
    timestamp_format: String,
    /// See [`ExcelOutputConfig::compression_level`].
    compression_level: u8,
    /// See [`ExcelOutputConfig::fields`].
    fields: Option<Vec<Pick>>,
}

/// Checks everything that doesn't need the records.
fn check(c: ExcelOutputConfig) -> Result<Checked, Diagnostic> {
    let root = KeyPath::root();
    for (key, value) in [
        ("file", &c.file),
        ("date_format", &c.date_format),
        ("timestamp_format", &c.timestamp_format),
    ] {
        if value.trim().is_empty() {
            return Err(
                Diagnostic::error(format!("\"{key}\" can't be empty.")).at_path(root.key(key))
            );
        }
    }
    crate::vfs::check_name(&c.file, root.clone().key("file"))?;
    if !(1..=9).contains(&c.compression_level) {
        return Err(Diagnostic::error(format!(
            "\"compression_level\" must be 1 to 9, not {}.",
            c.compression_level
        ))
        .at_path(root.key("compression_level")));
    }
    // The library knows Excel's sheet name rules; ask it on a scratch sheet.
    Worksheet::new().set_name(&c.sheet).map_err(|e| {
        Diagnostic::error(format!("\"{}\" can't name a sheet.", c.sheet))
            .with_detail(e.to_string())
            .at_path(root.clone().key("sheet"))
    })?;
    let fields = c.fields.map(|f| {
        f.into_iter()
            .map(|f| Pick {
                name: f.name,
                key: f.key,
                format: f.format,
            })
            .collect::<Vec<_>>()
    });
    if let Some(fields) = &fields {
        file_write::check_fields(fields)?;
        if fields.len() > MAX_COLUMNS {
            return Err(Diagnostic::error(format!(
                "A sheet holds at most {MAX_COLUMNS} columns; {} fields are listed.",
                fields.len()
            ))
            .at_path(root.key("fields")));
        }
    }
    Ok(Checked {
        file: c.file,
        storage: c.storage,
        sheet: c.sheet,
        header: c.header,
        append: c.append,
        date_format: c.date_format,
        timestamp_format: c.timestamp_format,
        compression_level: c.compression_level,
        fields,
    })
}
