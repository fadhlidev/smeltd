//! `csv_file_input`: reads records from a CSV file.
//!
//! ```yaml
//! - id: customers
//!   type: csv_file_input
//!   file: data/customers.csv      # relative to the definition's folder
//!   header: true                  # first line holds names (skipped)
//!   delimiter: ","
//!   quote: "\""
//!   fields:                       # one per value, in file order
//!     - { name: id, type: integer }
//!     - { name: name }
//!     - { name: born, type: date, format: { mask: "%d/%m/%Y" } }
//!     - { name: amount, type: big_number, scale: 2 }
//! ```
//!
//! Values are matched to `fields` by position. Every value is read as text
//! and then converted like any other text in smeltd, so masks behave the
//! same everywhere. An empty value is null. A record with a value that
//! doesn't fit its type goes down the error link as read (all text), code
//! `bad_value`; without an error link the node fails. A record with the
//! wrong number of values, or bytes that aren't UTF-8, fail the node.
//!
//! The file is read in chunks and parsed incrementally, so memory stays
//! bounded whatever the file size.

#[cfg(test)]
mod failure_tests;
mod read;
#[cfg(test)]
mod tests;

use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use super::file_read::{self, TextField};
use crate::pipeline::Node;
use crate::registry::{Category, NodeSpec};
use read::Reader;

/// Node type marker.
pub struct CsvFileInput;

/// Config of [`CsvFileInput`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct CsvFileInputConfig {
    /// File to read. Relative names start at the definition's folder, else
    /// the project folder. `in/a.zip!orders.csv` reads a file inside a zip
    /// archive, and `.gz` files are decompressed as they are read.
    pub file: String,
    /// Login for remote files (`s3://`, `gs://`, `azblob://`, `ftp://`,
    /// `sftp://`, `http://`): the name of a file in the project's `storages/` folder.
    /// Left out, the environment's default login is used.
    #[serde(default)]
    pub storage: Option<crate::vfs::StorageRef>,
    /// Whether the first line holds field names. It is skipped, not checked:
    /// values are matched to `fields` by position.
    #[serde(default = "yes")]
    pub header: bool,
    /// Character between values. One ASCII character.
    #[serde(default = "comma")]
    pub delimiter: String,
    /// Character around values that hold delimiters or line breaks; doubled
    /// inside a value for itself. One ASCII character.
    #[serde(default = "double_quote")]
    pub quote: String,
    /// Fields of every record, in the order their values appear.
    pub fields: Vec<TextField>,
}

/// Default for `header`.
fn yes() -> bool {
    true
}

/// Default delimiter.
fn comma() -> String {
    ",".to_owned()
}

/// Default quote.
fn double_quote() -> String {
    "\"".to_owned()
}

impl NodeSpec for CsvFileInput {
    const TYPE: &'static str = "csv_file_input";
    const CATEGORY: Category = Category::Input;
    const ICON: &'static str = "file-text";
    type Config = CsvFileInputConfig;
    const DESCRIPTION: &'static str = "Reads records from a CSV file.";
    const EXAMPLE: &'static str = r#"- id: customers
  type: csv_file_input
  file: data/customers.csv      # relative to the definition's folder
  header: true                  # first line holds names (skipped)
  delimiter: ","
  quote: "\""
  fields:                       # one per value, in file order
    - { name: id, type: integer }
    - { name: name }
    - { name: born, type: date, format: { mask: "%d/%m/%Y" } }
    - { name: amount, type: big_number, scale: 2 }
"#;

    /// Checks the config and prepares every conversion; the file itself is
    /// opened only when the node runs.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        Ok(Box::new(Reader::new(config, file_read::CHUNK_BYTES)?))
    }
}

/// The checked config, with characters as bytes.
struct Checked {
    /// File as written in the config.
    file: String,
    /// See [`CsvFileInputConfig::storage`].
    storage: Option<crate::vfs::StorageRef>,
    /// See [`CsvFileInputConfig::header`].
    header: bool,
    /// Delimiter byte.
    delimiter: u8,
    /// Quote byte.
    quote: u8,
    /// Fields, in file order.
    fields: Vec<TextField>,
}

/// Checks everything that doesn't need the file.
fn check(c: CsvFileInputConfig) -> Result<Checked, Diagnostic> {
    let root = KeyPath::root();
    file_read::check_file(&c.file)?;
    let delimiter = file_read::one_ascii(&c.delimiter, "delimiter")?;
    let quote = file_read::one_ascii(&c.quote, "quote")?;
    if quote == delimiter {
        return Err(
            Diagnostic::error("\"quote\" and \"delimiter\" must be different characters.")
                .at_path(root.key("quote")),
        );
    }
    file_read::check_fields(&c.fields, false)?;
    Ok(Checked {
        file: c.file,
        storage: c.storage,
        header: c.header,
        delimiter,
        quote,
        fields: c.fields,
    })
}
