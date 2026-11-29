//! `text_file_output`: writes incoming records to a delimited text file,
//! in any common character set, optionally gzip-compressed, and passes the
//! records on unchanged.
//!
//! ```yaml
//! - id: save
//!   type: text_file_output
//!   file: out/orders.csv          # relative to the definition's folder
//!   header: true                  # first line names the fields
//!   delimiter: ";"                # default ,
//!   quote: "\""                   # default "
//!   quote_all: false              # quote only values that need it
//!   "null": ""                    # text for a missing value (key quoted: bare null is YAML null)
//!   line_end: lf                  # or crlf
//!   encoding: windows-1252        # default UTF-8
//!   compression: gzip             # default none
//!   append: false                 # add to the end instead of replacing
//!   fields:                       # optional: which fields, in which order
//!     - { name: id }
//!     - { name: total, format: { mask: "#,##0.00", decimal: ",", grouping: "." } }
//!     - { name: day, format: { mask: "%d/%m/%Y" } }
//! ```
//!
//! Without `fields` every incoming field is written in incoming order, in
//! the plain text form smeltd shows anywhere else. A `format` writes
//! numbers and dates with a mask, like any other conversion to text.
//!
//! A new file appears only when the node finishes; until then it is
//! written under a hidden temporary name next to it, so a failed run never
//! leaves half a file (an old file stays as it was). With `append` the
//! records go to the end of the file in place, and the header is written
//! only when the file was empty. With no records at all the file is still
//! created (header only). The node runs as a single copy, so records keep
//! their order.

#[cfg(test)]
mod tests;
mod write;

use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use super::file_read;
use super::file_write::{self, Charset, Pick};
use crate::pipeline::Node;
use crate::registry::{Category, NodeSpec};
use crate::types::Format;
use write::Writer;

/// Node type marker.
pub struct TextFileOutput;

/// Config of [`TextFileOutput`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct TextFileOutputConfig {
    /// File to write. Relative names start at the definition's folder,
    /// else the project folder. Missing folders are created.
    pub file: String,
    /// Login for remote files (`s3://`, `gs://`, `azblob://`, `ftp://`,
    /// `sftp://`, `http://`): the name of a file in the project's `storages/` folder.
    /// Left out, the environment's default login is used.
    #[serde(default)]
    pub storage: Option<crate::vfs::StorageRef>,
    /// Whether the first line names the fields.
    #[serde(default = "yes")]
    pub header: bool,
    /// Character between values (default `,`). One ASCII character.
    #[serde(default)]
    pub delimiter: Option<String>,
    /// Character around values holding delimiters, quotes or line breaks
    /// (default `"`), doubled inside a value for itself.
    #[serde(default)]
    pub quote: Option<String>,
    /// Quote every value, not only those that need it.
    #[serde(default)]
    pub quote_all: bool,
    /// Text written for a missing value. Defaults to nothing.
    #[serde(default)]
    pub null: String,
    /// Line ending.
    #[serde(default)]
    pub line_end: LineEnd,
    /// Character set of the file, e.g. `UTF-8`, `windows-1252`, `UTF-16LE`.
    #[serde(default = "utf8")]
    pub encoding: String,
    /// Compression of the file.
    #[serde(default)]
    pub compression: Compression,
    /// Add to the end of an existing file instead of replacing it.
    #[serde(default)]
    pub append: bool,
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
    /// How a number or date is written, e.g. `mask: "%d/%m/%Y"`.
    #[serde(default)]
    pub format: Option<Format>,
}

/// Line ending of every record.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum LineEnd {
    /// `\n`.
    #[default]
    Lf,
    /// `\r\n`.
    Crlf,
}

/// Compression of the file.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum Compression {
    /// Plain text.
    #[default]
    None,
    /// Gzip.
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

impl NodeSpec for TextFileOutput {
    const TYPE: &'static str = "text_file_output";
    const CATEGORY: Category = Category::Output;
    const ICON: &'static str = "file-output";
    type Config = TextFileOutputConfig;
    const DESCRIPTION: &'static str = "Writes incoming records to a delimited text file, in any common character set, optionally gzip-compressed, and passes the records on unchanged.";
    const EXAMPLE: &'static str = r##"- id: save
  type: text_file_output
  file: out/orders.csv          # relative to the definition's folder
  header: true                  # first line names the fields
  delimiter: ";"                # default ,
  quote: "\""                   # default "
  quote_all: false              # quote only values that need it
  "null": ""                    # text for a missing value (key quoted: bare null is YAML null)
  line_end: lf                  # or crlf
  encoding: windows-1252        # default UTF-8
  compression: gzip             # default none
  append: false                 # add to the end instead of replacing
  fields:                       # optional: which fields, in which order
    - { name: id }
    - { name: total, format: { mask: "#,##0.00", decimal: ",", grouping: "." } }
    - { name: day, format: { mask: "%d/%m/%Y" } }
"##;
    /// One file, written in arrival order.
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
    /// See [`TextFileOutputConfig::storage`].
    storage: Option<crate::vfs::StorageRef>,
    /// See [`TextFileOutputConfig::header`].
    header: bool,
    /// Delimiter byte.
    delimiter: u8,
    /// Quote byte.
    quote: u8,
    /// See [`TextFileOutputConfig::quote_all`].
    quote_all: bool,
    /// See [`TextFileOutputConfig::null`].
    null: String,
    /// See [`TextFileOutputConfig::line_end`].
    line_end: LineEnd,
    /// Character set.
    charset: Charset,
    /// Gzip-compress.
    gzip: bool,
    /// See [`TextFileOutputConfig::append`].
    append: bool,
    /// See [`TextFileOutputConfig::fields`].
    fields: Option<Vec<Pick>>,
}

/// Checks everything that doesn't need the records.
fn check(c: TextFileOutputConfig) -> Result<Checked, Diagnostic> {
    let root = KeyPath::root();
    if c.file.trim().is_empty() {
        return Err(Diagnostic::error("\"file\" needs a file name.").at_path(root.key("file")));
    }
    crate::vfs::check_name(&c.file, root.clone().key("file"))?;
    let delimiter = file_read::one_ascii(c.delimiter.as_deref().unwrap_or(","), "delimiter")?;
    let quote = file_read::one_ascii(c.quote.as_deref().unwrap_or("\""), "quote")?;
    if quote == delimiter {
        return Err(
            Diagnostic::error("\"quote\" and \"delimiter\" must be different characters.")
                .at_path(root.key("quote")),
        );
    }
    let charset = Charset::parse(&c.encoding)?;
    let fields = c.fields.map(|f| {
        f.into_iter()
            .map(|f| Pick {
                name: f.name,
                key: None,
                format: f.format,
            })
            .collect::<Vec<_>>()
    });
    if let Some(fields) = &fields {
        file_write::check_fields(fields)?;
    }
    Ok(Checked {
        file: c.file,
        storage: c.storage,
        header: c.header,
        delimiter,
        quote,
        quote_all: c.quote_all,
        null: c.null,
        line_end: c.line_end,
        charset,
        gzip: c.compression == Compression::Gzip,
        append: c.append,
        fields,
    })
}
