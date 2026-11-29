//! `json_output`: writes incoming records as JSON, to a file, into a new
//! field of every record, or both, and passes the records on.
//!
//! ```yaml
//! - id: save
//!   type: json_output
//!   file: out/orders.json         # optional, relative to the definition
//!   layout: array                 # [ {...}, {...} ]; or `lines`, one per line
//!   block: orders                 # optional: { "orders": [ ... ] } (array only)
//!   output_field: doc             # optional: each record's JSON in a new field
//!   nulls: true                   # write missing values as null (default)
//!   encoding: UTF-8               # default UTF-8
//!   compression: gzip             # default none
//!   append: false                 # add lines to the end (`lines` only)
//!   fields:                       # optional: which fields, in which order
//!     - { name: id }
//!     - { name: total, key: amount }
//!     - { name: day, format: { mask: "%d/%m/%Y" } }
//! ```
//!
//! At least one of `file` and `output_field` is needed. Each record
//! becomes one JSON object: numbers and booleans stay JSON numbers and
//! booleans, dates and timestamps become ISO text, binary values hex
//! text, and `json` fields are written as the JSON they hold. `key` writes
//! a field under another name; `format` writes it as text with a mask.
//!
//! `output_field` adds a `json` field holding the object of that record.
//! A file appears only when the node finishes, as with every file output;
//! with `append` the lines go to the end in place. With no records the
//! file holds an empty array (or block). The node runs as a single copy,
//! so records keep their order.

mod encode;
#[cfg(test)]
mod tests;
mod write;

use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use super::file_write::{Charset, Pick};
use crate::pipeline::Node;
use crate::registry::{Category, NodeSpec};
use crate::types::Format;
use write::Writer;

/// Node type marker.
pub struct JsonOutput;

/// Config of [`JsonOutput`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct JsonOutputConfig {
    /// File to write. Relative names start at the definition's folder,
    /// else the project folder. Missing folders are created.
    #[serde(default)]
    pub file: Option<String>,
    /// Login for remote files (`s3://`, `gs://`, `azblob://`, `ftp://`,
    /// `sftp://`, `http://`): the name of a file in the project's `storages/` folder.
    /// Left out, the environment's default login is used.
    #[serde(default)]
    pub storage: Option<crate::vfs::StorageRef>,
    /// How records are laid out in the file.
    #[serde(default)]
    pub layout: Layout,
    /// Name of the one key of an object around the array of records.
    #[serde(default)]
    pub block: Option<String>,
    /// New field holding each record as JSON.
    #[serde(default)]
    pub output_field: Option<String>,
    /// Write missing values as `null` instead of leaving the key out.
    #[serde(default = "yes")]
    pub nulls: bool,
    /// Character set of the file, e.g. `UTF-8`, `UTF-16LE`.
    #[serde(default = "utf8")]
    pub encoding: String,
    /// Compression of the file.
    #[serde(default)]
    pub compression: Compression,
    /// Add lines to the end of an existing file (`lines` layout only).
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
    /// Key it is written under. Defaults to `name`.
    #[serde(default)]
    pub key: Option<String>,
    /// Write a number or date as text with this format.
    #[serde(default)]
    pub format: Option<Format>,
}

/// How records are laid out in the file.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum Layout {
    /// One JSON array of objects.
    #[default]
    Array,
    /// One object per line (JSON Lines).
    Lines,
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

/// Default for `nulls`.
fn yes() -> bool {
    true
}

/// Default character set.
fn utf8() -> String {
    "UTF-8".to_owned()
}

impl NodeSpec for JsonOutput {
    const TYPE: &'static str = "json_output";
    const CATEGORY: Category = Category::Output;
    const ICON: &'static str = "file-json";
    type Config = JsonOutputConfig;
    const DESCRIPTION: &'static str = "Writes incoming records as JSON, to a file, into a new field of every record, or both, and passes the records on.";
    const EXAMPLE: &'static str = r#"- id: save
  type: json_output
  file: out/orders.json         # optional, relative to the definition
  layout: array                 # [ {...}, {...} ]; or `lines`, one per line
  block: orders                 # optional: { "orders": [ ... ] } (array only)
  output_field: doc             # optional: each record's JSON in a new field
  nulls: true                   # write missing values as null (default)
  encoding: UTF-8               # default UTF-8
  compression: gzip             # default none
  append: false                 # add lines to the end (`lines` only)
  fields:                       # optional: which fields, in which order
    - { name: id }
    - { name: total, key: amount }
    - { name: day, format: { mask: "%d/%m/%Y" } }
"#;
    /// One file, written in arrival order.
    const SINGLE_COPY: bool = true;

    /// Checks the config; the file is opened only when the node runs.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        Ok(Box::new(Writer::new(check(config)?)))
    }
}

/// The checked file settings.
pub(crate) struct Target {
    /// File as written in the config.
    file: String,
    /// See [`JsonOutputConfig::storage`].
    storage: Option<crate::vfs::StorageRef>,
    /// See [`JsonOutputConfig::layout`].
    layout: Layout,
    /// See [`JsonOutputConfig::block`].
    block: Option<String>,
    /// Character set.
    charset: Charset,
    /// Gzip-compress.
    gzip: bool,
    /// See [`JsonOutputConfig::append`].
    append: bool,
}

/// The checked config.
pub(crate) struct Checked {
    /// Where the file goes, when one is written.
    target: Option<Target>,
    /// See [`JsonOutputConfig::output_field`].
    output_field: Option<String>,
    /// See [`JsonOutputConfig::nulls`].
    nulls: bool,
    /// See [`JsonOutputConfig::fields`].
    fields: Option<Vec<Pick>>,
}

/// Checks everything that doesn't need the records.
fn check(c: JsonOutputConfig) -> Result<Checked, Diagnostic> {
    let root = KeyPath::root();
    let blank = |s: &Option<String>| s.as_deref().is_some_and(|s| s.trim().is_empty());
    for (key, value) in [
        ("file", &c.file),
        ("output_field", &c.output_field),
        ("block", &c.block),
    ] {
        if blank(value) {
            return Err(
                Diagnostic::error(format!("\"{key}\" can't be empty.")).at_path(root.key(key))
            );
        }
    }
    if c.file.is_none() && c.output_field.is_none() {
        return Err(Diagnostic::error(
            "Nothing to write: set \"file\", \"output_field\", or both.",
        )
        .at_path(root));
    }
    match (&c.file, &c.storage) {
        (Some(f), _) => crate::vfs::check_name(f, root.clone().key("file"))?,
        (None, Some(_)) => {
            return Err(
                Diagnostic::error("\"storage\" only applies when writing a \"file\".")
                    .at_path(root.key("storage")),
            );
        }
        (None, None) => {}
    }
    if c.layout == Layout::Lines && c.block.is_some() {
        return Err(Diagnostic::error(
            "\"block\" wraps one array; it doesn't fit the \"lines\" layout.",
        )
        .at_path(root.key("block")));
    }
    if c.append && c.layout == Layout::Array {
        return Err(Diagnostic::error(
            "Only the \"lines\" layout can be appended to; one array can't grow in place.",
        )
        .at_path(root.key("append")));
    }
    let charset = Charset::parse(&c.encoding)?;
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
        super::file_write::check_fields(fields)?;
    }
    Ok(Checked {
        target: c.file.map(|file| Target {
            file,
            storage: c.storage,
            layout: c.layout,
            block: c.block,
            charset,
            gzip: c.compression == Compression::Gzip,
            append: c.append,
        }),
        output_field: c.output_field,
        nulls: c.nulls,
        fields,
    })
}
