//! `excel_input`: reads records from spreadsheet workbooks (xlsx, xlsm,
//! xlsb, xls and ods).
//!
//! ```yaml
//! - id: sales
//!   type: excel_input
//!   file: in/sales-*.xlsx         # one file, or a pattern in its folder
//!   sheets: [Q1, Q2]              # default: the first sheet
//!   header: true                  # first row holds names (skipped)
//!   skip_rows: 0                  # rows above the header to skip
//!   file_name_field: source       # optional: which file each record is from
//!   fields:                       # one per column, from column A
//!     - { name: id, type: integer }
//!     - { name: day, type: date }
//!     - { name: amount, type: big_number, scale: 2 }
//! ```
//!
//! Columns are matched to `fields` by position, starting at column A.
//! Every cell is read as text and then typed like any other text in
//! smeltd: numbers as written (`3`, `2.5`), booleans as `true`/`false`,
//! date cells as ISO dates or date-times, or with the field's `mask` when
//! it has one, so a mask describes text cells and date cells alike. Number
//! fields take no `format`: number cells already hold numbers. Empty cells
//! are null; rows whose fields are all empty are skipped.
//!
//! A cell holding an error (such as `#DIV/0!`) sends its record down the
//! error link, code `bad_cell`; a value that doesn't fit its type, code
//! `bad_value`. Without an error link the node fails. A file that isn't a
//! workbook, or a sheet it lacks, fails the node.
//!
//! Every file matching the pattern is read in name order, and in each the
//! sheets in the order listed. A sheet is read whole into memory before
//! its records go out, as the workbook formats require.

mod cells;
mod read;
#[cfg(test)]
mod tests;

use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath, ValueType};

use super::file_read::{self, TextField, Typing};
use crate::pipeline::Node;
use crate::registry::{Category, NodeSpec};
use crate::types::Format;
use read::Reader;

/// Node type marker.
pub struct ExcelInput;

/// Config of [`ExcelInput`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ExcelInputConfig {
    /// Workbook to read, or a pattern such as `in/*.xlsx` for every
    /// matching file of a folder. Relative names start at the definition's
    /// folder, else the project folder.
    /// A `.zip` archive stands for the files in it, `in/a.zip!*.xlsx` picks
    /// files inside one, and `.gz` files are decompressed as they are read.
    pub file: String,
    /// Login for remote files (`s3://`, `gs://`, `azblob://`, `ftp://`,
    /// `sftp://`, `http://`): the name of a file in the project's `storages/` folder.
    /// Left out, the environment's default login is used.
    #[serde(default)]
    pub storage: Option<crate::vfs::StorageRef>,
    /// Sheets to read, in order. Leave out to read the first sheet.
    #[serde(default)]
    pub sheets: Vec<String>,
    /// Whether the first row with a value (after `skip_rows`) holds field
    /// names. It is skipped, not checked: columns are matched to `fields`
    /// by position.
    #[serde(default = "yes")]
    pub header: bool,
    /// Rows to skip at the top of each sheet, counted from row 1, before
    /// the header.
    #[serde(default)]
    pub skip_rows: u32,
    /// Name of an extra text field holding the path of the file each record
    /// came from. Leave out for none.
    #[serde(default)]
    pub file_name_field: Option<String>,
    /// Fields of every record, one per column from column A.
    pub fields: Vec<TextField>,
}

/// Default for `header`.
fn yes() -> bool {
    true
}

impl NodeSpec for ExcelInput {
    const TYPE: &'static str = "excel_input";
    const CATEGORY: Category = Category::Input;
    const ICON: &'static str = "sheet";
    type Config = ExcelInputConfig;
    const DESCRIPTION: &'static str =
        "Reads records from spreadsheet workbooks (xlsx, xlsm, xlsb, xls and ods).";
    const EXAMPLE: &'static str = r#"- id: sales
  type: excel_input
  file: in/sales-*.xlsx         # one file, or a pattern in its folder
  sheets: [Q1, Q2]              # default: the first sheet
  header: true                  # first row holds names (skipped)
  skip_rows: 0                  # rows above the header to skip
  file_name_field: source       # optional: which file each record is from
  fields:                       # one per column, from column A
    - { name: id, type: integer }
    - { name: day, type: date }
    - { name: amount, type: big_number, scale: 2 }
"#;

    /// Checks the config and prepares every conversion; workbooks are
    /// opened only when the node runs.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        Ok(Box::new(Reader::new(check(config)?)))
    }
}

/// The checked config.
struct Checked {
    /// File or pattern as written.
    file: String,
    /// See [`ExcelInputConfig::storage`].
    storage: Option<crate::vfs::StorageRef>,
    /// Sheets to read; empty for the first one.
    sheets: Vec<String>,
    /// Rows skipped at the top of each sheet, before the header.
    skip_rows: u32,
    /// Whether a header row follows them.
    header: bool,
    /// Fields, in column order.
    fields: Vec<TextField>,
    /// Typing of the text read.
    typing: Typing,
}

/// Checks everything that doesn't need the workbook: the file name,
/// sheet names set and unique, fields, and the file name field.
///
/// # Errors
/// The first problem, pointed at the key at fault.
fn check(c: ExcelInputConfig) -> Result<Checked, Diagnostic> {
    file_read::check_file(&c.file)?;
    for (i, s) in c.sheets.iter().enumerate() {
        let at = KeyPath::root().key("sheets").index(i);
        if s.trim().is_empty() {
            return Err(Diagnostic::error("A sheet needs a name.").at_path(at));
        }
        if c.sheets[..i].contains(s) {
            return Err(Diagnostic::error(format!("Sheet \"{s}\" is listed twice.")).at_path(at));
        }
    }
    file_read::check_fields(&c.fields, false)?;
    for (i, f) in c.fields.iter().enumerate() {
        let number = matches!(
            f.ty,
            ValueType::Integer | ValueType::Number | ValueType::BigNumber
        );
        if number && f.format != Format::default() {
            return Err(Diagnostic::error(format!(
                "Field \"{}\" is a number; number cells need no \"format\".",
                f.name
            ))
            .at_path(KeyPath::root().key("fields").index(i).key("format")));
        }
    }
    if let Some(n) = &c.file_name_field {
        file_read::check_name_field(n, c.fields.iter().map(|f| f.name.as_str()))?;
    }
    let typing = Typing::new(&c.fields, c.file_name_field.as_deref())?;
    Ok(Checked {
        file: c.file,
        storage: c.storage,
        sheets: c.sheets,
        skip_rows: c.skip_rows,
        header: c.header,
        fields: c.fields,
        typing,
    })
}
