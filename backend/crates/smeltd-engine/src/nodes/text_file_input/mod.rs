//! `text_file_input`: reads records from text files, delimited or fixed
//! width, in any common character set, optionally gzip-compressed.
//!
//! ```yaml
//! - id: orders
//!   type: text_file_input
//!   file: in/orders-*.txt         # one file, or a pattern in its folder
//!   format: fixed                 # or delimited (the default)
//!   header: true                  # first line holds names (skipped)
//!   encoding: windows-1252        # default UTF-8
//!   compression: gzip             # default none
//!   file_name_field: source       # optional: which file each record is from
//!   fields:
//!     - { name: id, type: integer, width: 6 }
//!     - { name: name, width: 20 }
//!     - { name: day, type: date, width: 8, format: { mask: "%Y%m%d" } }
//! ```
//!
//! Delimited text takes `delimiter` (default `,`) and `quote` (default
//! `"`); fixed-width text takes a `width` (in characters) per field and
//! trims spaces around each value. Either way values are matched to
//! `fields` by position, an empty value is null, and values are typed like
//! any other text in smeltd. A value that doesn't fit its type sends the
//! record (as read) down the error link, code `bad_value`; without an
//! error link the node fails. Text that doesn't fit the character set,
//! broken gzip data, or a delimited record with the wrong number of values
//! fail the node. A pattern reads every matching file in name order.
//!
//! Files are read in chunks and parsed incrementally, so memory stays
//! bounded whatever the file size.

#[cfg(test)]
mod failure_tests;
mod fixed;
mod read;
#[cfg(test)]
mod tests;
mod unpack;

use encoding_rs::Encoding;
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use super::file_read::{self, TextField};
use crate::pipeline::Node;
use crate::registry::{Category, NodeSpec};
use read::Reader;

/// Node type marker.
pub struct TextFileInput;

/// Config of [`TextFileInput`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct TextFileInputConfig {
    /// File to read, or a pattern such as `in/*.txt` for every matching
    /// file of a folder. Relative names start at the definition's folder,
    /// else the project folder.
    /// A `.zip` archive stands for the files in it, `in/a.zip!*.txt` picks
    /// files inside one, and `.gz` files are decompressed as they are read.
    pub file: String,
    /// Login for remote files (`s3://`, `gs://`, `azblob://`, `ftp://`,
    /// `sftp://`, `http://`): the name of a file in the project's `storages/` folder.
    /// Left out, the environment's default login is used.
    #[serde(default)]
    pub storage: Option<crate::vfs::StorageRef>,
    /// How values are laid out in a record.
    #[serde(default)]
    pub format: TextFormat,
    /// Whether the first line holds field names. It is skipped, not checked.
    #[serde(default = "yes")]
    pub header: bool,
    /// Delimited text: character between values (default `,`).
    #[serde(default)]
    pub delimiter: Option<String>,
    /// Delimited text: character around values holding delimiters or line
    /// breaks (default `"`), doubled inside a value for itself.
    #[serde(default)]
    pub quote: Option<String>,
    /// Character set of the file, e.g. `UTF-8`, `windows-1252`, `UTF-16LE`.
    #[serde(default = "utf8")]
    pub encoding: String,
    /// Compression of the file.
    #[serde(default)]
    pub compression: Compression,
    /// Name of an extra text field holding the path of the file each record
    /// came from. Leave out for none.
    #[serde(default)]
    pub file_name_field: Option<String>,
    /// Fields of every record, in the order their values appear.
    pub fields: Vec<TextField>,
}

/// Layout of the values in a record.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum TextFormat {
    /// Values separated by a delimiter, optionally quoted.
    #[default]
    Delimited,
    /// Values at fixed positions, each `width` characters.
    Fixed,
}

/// Compression of a file.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum Compression {
    /// Plain text.
    #[default]
    None,
    /// Gzip (one or several members).
    Gzip,
}

/// Default for `header`.
fn yes() -> bool {
    true
}

/// Default character set.
fn utf8() -> String {
    "UTF-8".to_owned()
}

impl NodeSpec for TextFileInput {
    const TYPE: &'static str = "text_file_input";
    const CATEGORY: Category = Category::Input;
    const ICON: &'static str = "file-input";
    type Config = TextFileInputConfig;
    const DESCRIPTION: &'static str = "Reads records from text files, delimited or fixed width, in any common character set, optionally gzip-compressed.";
    const EXAMPLE: &'static str = r#"- id: orders
  type: text_file_input
  file: in/orders-*.txt         # one file, or a pattern in its folder
  format: fixed                 # or delimited (the default)
  header: true                  # first line holds names (skipped)
  encoding: windows-1252        # default UTF-8
  compression: gzip             # default none
  file_name_field: source       # optional: which file each record is from
  fields:
    - { name: id, type: integer, width: 6 }
    - { name: name, width: 20 }
    - { name: day, type: date, width: 8, format: { mask: "%Y%m%d" } }
"#;

    /// Checks the config and prepares every conversion; files are found
    /// and opened only when the node runs.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        Ok(Box::new(Reader::new(config, file_read::CHUNK_BYTES)?))
    }
}

/// How records are cut, checked.
enum Layout {
    /// Delimiter and quote bytes.
    Delimited {
        /// Delimiter byte.
        delimiter: u8,
        /// Quote byte.
        quote: u8,
    },
    /// Width of each field, in characters.
    Fixed(Vec<usize>),
}

/// The checked config.
struct Checked {
    /// File or pattern as written in the config.
    file: String,
    /// See [`TextFileInputConfig::storage`].
    storage: Option<crate::vfs::StorageRef>,
    /// See [`TextFileInputConfig::header`].
    header: bool,
    /// How records are cut.
    layout: Layout,
    /// Character set.
    encoding: &'static Encoding,
    /// Whether files are gzip-compressed.
    gzip: bool,
    /// See [`TextFileInputConfig::file_name_field`].
    file_name_field: Option<String>,
    /// Fields, in file order.
    fields: Vec<TextField>,
}

/// Checks everything that doesn't need the files.
fn check(c: TextFileInputConfig) -> Result<Checked, Diagnostic> {
    let root = KeyPath::root();
    file_read::check_file(&c.file)?;
    let fixed = c.format == TextFormat::Fixed;
    file_read::check_fields(&c.fields, fixed)?;
    let layout = if fixed {
        for key in ["delimiter", "quote"] {
            let set = if key == "delimiter" {
                &c.delimiter
            } else {
                &c.quote
            };
            if set.is_some() {
                return Err(Diagnostic::error(format!(
                    "\"{key}\" only applies to delimited records (format: delimited)."
                ))
                .at_path(root.clone().key(key)));
            }
        }
        Layout::Fixed(c.fields.iter().map(|f| f.width.unwrap_or(1)).collect())
    } else {
        let delimiter = file_read::one_ascii(c.delimiter.as_deref().unwrap_or(","), "delimiter")?;
        let quote = file_read::one_ascii(c.quote.as_deref().unwrap_or("\""), "quote")?;
        if quote == delimiter {
            return Err(Diagnostic::error(
                "\"quote\" and \"delimiter\" must be different characters.",
            )
            .at_path(root.key("quote")));
        }
        Layout::Delimited { delimiter, quote }
    };
    let encoding =
        Encoding::for_label_no_replacement(c.encoding.trim().as_bytes()).ok_or_else(|| {
            Diagnostic::error(format!(
            "\"{}\" isn't a known character set. Try UTF-8, ISO-8859-1, windows-1252 or UTF-16LE.",
            c.encoding
        ))
        .at_path(KeyPath::root().key("encoding"))
        })?;
    if let Some(name) = &c.file_name_field {
        check_file_name_field(name, &c.fields)?;
    }
    Ok(Checked {
        file: c.file,
        storage: c.storage,
        header: c.header,
        layout,
        encoding,
        gzip: c.compression == Compression::Gzip,
        file_name_field: c.file_name_field,
        fields: c.fields,
    })
}

/// Checks `file_name_field`: set, and not the name of a field.
fn check_file_name_field(name: &str, fields: &[TextField]) -> Result<(), Diagnostic> {
    let at = KeyPath::root().key("file_name_field");
    if name.trim().is_empty() {
        return Err(Diagnostic::error("\"file_name_field\" needs a field name.").at_path(at));
    }
    if fields.iter().any(|f| f.name == name) {
        return Err(Diagnostic::error(format!(
            "\"{name}\" is already a field. Pick another name for the file name field."
        ))
        .at_path(at));
    }
    Ok(())
}
