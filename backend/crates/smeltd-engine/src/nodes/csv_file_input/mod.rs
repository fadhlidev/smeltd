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

use std::collections::HashSet;

use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath, ValueType};

use crate::pipeline::Node;
use crate::registry::NodeSpec;
use crate::types::{self, Format};
use read::Reader;

/// Node type marker.
pub struct CsvFileInput;

/// Config of [`CsvFileInput`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct CsvFileInputConfig {
    /// File to read. Relative names start at the definition's folder, else
    /// the project folder.
    pub file: String,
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
    pub fields: Vec<CsvField>,
}

/// One field of [`CsvFileInputConfig::fields`].
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct CsvField {
    /// Field name.
    pub name: String,
    /// Field type. Defaults to text.
    #[serde(rename = "type", default = "string_type")]
    pub ty: ValueType,
    /// Digits after the point, for `big_number`.
    #[serde(default)]
    pub scale: Option<i8>,
    /// How the text is read, e.g. `mask: "%d/%m/%Y"` for dates.
    #[serde(default)]
    pub format: Format,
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

/// Default field type.
fn string_type() -> ValueType {
    ValueType::String
}

/// Read size used by the node: large enough that per-read overhead
/// disappears, small enough to keep memory flat.
const CHUNK_BYTES: usize = 256 * 1024;

impl NodeSpec for CsvFileInput {
    const TYPE: &'static str = "csv_file_input";
    type Config = CsvFileInputConfig;

    /// Checks the config and prepares every conversion; the file itself is
    /// opened only when the node runs.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        Ok(Box::new(Reader::new(config, CHUNK_BYTES)?))
    }
}

/// The checked config, with characters as bytes.
struct Checked {
    /// File as written in the config.
    file: String,
    /// See [`CsvFileInputConfig::header`].
    header: bool,
    /// Delimiter byte.
    delimiter: u8,
    /// Quote byte.
    quote: u8,
    /// Fields, in file order.
    fields: Vec<CsvField>,
}

/// Checks everything that doesn't need the file.
fn check(c: CsvFileInputConfig) -> Result<Checked, Diagnostic> {
    let root = KeyPath::root();
    if c.file.trim().is_empty() {
        return Err(Diagnostic::error("\"file\" needs a file name.").at_path(root.key("file")));
    }
    let delimiter = one_ascii(&c.delimiter, "delimiter")?;
    let quote = one_ascii(&c.quote, "quote")?;
    if quote == delimiter {
        return Err(
            Diagnostic::error("\"quote\" and \"delimiter\" must be different characters.")
                .at_path(root.key("quote")),
        );
    }
    if c.fields.is_empty() {
        return Err(Diagnostic::error(
            "\"fields\" needs at least one field, one per value in a record.",
        )
        .at_path(root.key("fields")));
    }
    let mut names = HashSet::new();
    for (i, f) in c.fields.iter().enumerate() {
        check_field(f, &root.clone().key("fields").index(i), &mut names)?;
    }
    Ok(Checked {
        file: c.file,
        header: c.header,
        delimiter,
        quote,
        fields: c.fields,
    })
}

/// The single ASCII character `s` set under `key`.
fn one_ascii(s: &str, key: &str) -> Result<u8, Diagnostic> {
    match s.as_bytes() {
        [b] if b.is_ascii() => Ok(*b),
        _ => Err(Diagnostic::error(format!(
            "\"{key}\" must be exactly one ASCII character, such as , or ; or a tab."
        ))
        .with_detail(format!("got {s:?}"))
        .at_path(KeyPath::root().key(key))),
    }
}

/// Checks one field at `at`; `names` collects names seen so far.
fn check_field<'a>(
    f: &'a CsvField,
    at: &KeyPath,
    names: &mut HashSet<&'a str>,
) -> Result<(), Diagnostic> {
    if f.name.trim().is_empty() {
        return Err(
            Diagnostic::error("\"name\" needs a field name.").at_path(at.clone().key("name"))
        );
    }
    if !names.insert(f.name.as_str()) {
        return Err(Diagnostic::error(format!(
            "\"{}\" is listed twice. Each field needs its own name.",
            f.name
        ))
        .at_path(at.clone().key("name")));
    }
    if let Some(s) = f.scale {
        if f.ty != ValueType::BigNumber {
            return Err(
                Diagnostic::error("\"scale\" only applies with type: big_number.")
                    .at_path(at.clone().key("scale")),
            );
        }
        if !(0..=i8::try_from(types::DECIMAL_PRECISION).unwrap_or(i8::MAX)).contains(&s) {
            return Err(Diagnostic::error(format!(
                "\"scale\" must be between 0 and {}.",
                types::DECIMAL_PRECISION
            ))
            .at_path(at.clone().key("scale")));
        }
    }
    Ok(())
}
