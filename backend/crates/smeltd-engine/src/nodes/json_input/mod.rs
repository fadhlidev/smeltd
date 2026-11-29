//! `json_input`: pulls records out of JSON documents, read from files or
//! from a text field of incoming records, with JSONPath queries.
//!
//! ```yaml
//! - id: orders
//!   type: json_input
//!   file: in/orders-*.json        # one file, or a pattern in its folder
//!   file_name_field: source       # optional: which file each record is from
//!   fields:
//!     - { name: id, path: "$.orders[*].id", type: integer }
//!     - { name: total, path: "$.orders[*].total", type: number }
//!     - { name: shop, path: "$.shop.name" }
//! ```
//!
//! Or, for documents held in a field of the incoming records:
//!
//! ```yaml
//! - id: parse
//!   type: json_input
//!   source_field: payload
//!   fields: [{ name: id, path: "$.items[*].id", type: integer }]
//! ```
//!
//! Each path (RFC 9535 JSONPath) yields one value per record. Paths that
//! find many values must all find the same number; a path that finds one
//! value repeats it on every record, one that finds none gives null.
//! Strings are taken as they are, other values as written in JSON (objects
//! and arrays as compact JSON), then typed like any other text in smeltd.
//!
//! From files, every match of the pattern is read in name order; each file
//! is read whole, since a query can look anywhere in the document. Text
//! that isn't JSON, or paths finding numbers of values that don't line up,
//! fail the node.
//!
//! From a field, every incoming record is repeated once per record found
//! in its document, with the new fields added after its own. A document
//! finding nothing (or a null field) gives one record with the new fields
//! null, so no record is lost. A document that isn't JSON or doesn't line
//! up sends the incoming record down the error link (codes `bad_json`,
//! `bad_layout`). Either way a value that doesn't fit its type sends the
//! record down the error link, code `bad_value`; without an error link the
//! node fails.

mod extract;
mod field;
#[cfg(test)]
mod field_tests;
mod file;
#[cfg(test)]
mod tests;

use schemars::JsonSchema;
use serde::Deserialize;
use serde_json_path::JsonPath;
use smeltd_core::{Diagnostic, KeyPath, ValueType};

use super::file_read::{self, TextField, Typing};
use crate::pipeline::Node;
use crate::registry::{Category, NodeSpec};
use crate::types::Format;

/// Node type marker.
pub struct JsonInput;

/// Config of [`JsonInput`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct JsonInputConfig {
    /// File to read, or a pattern such as `in/*.json` for every matching
    /// file of a folder. Relative names start at the definition's folder,
    /// else the project folder. Set this or `source_field`.
    /// A `.zip` archive stands for the files in it, `in/a.zip!*.json` picks
    /// files inside one, and `.gz` files are decompressed as they are read.
    #[serde(default)]
    pub file: Option<String>,
    /// Login for remote files (`s3://`, `gs://`, `azblob://`, `ftp://`,
    /// `sftp://`, `http://`): the name of a file in the project's `storages/` folder.
    /// Left out, the environment's default login is used.
    #[serde(default)]
    pub storage: Option<crate::vfs::StorageRef>,
    /// Text field of the incoming records holding the documents. Set this
    /// or `file`.
    #[serde(default)]
    pub source_field: Option<String>,
    /// With `file`: name of an extra text field holding the path of the
    /// file each record came from. Leave out for none.
    #[serde(default)]
    pub file_name_field: Option<String>,
    /// Fields to pull out of each document.
    pub fields: Vec<JsonField>,
}

/// One field pulled out of a document.
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct JsonField {
    /// Field name.
    pub name: String,
    /// JSONPath query finding the values, e.g. `$.orders[*].id`.
    pub path: String,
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

/// Default field type.
fn string_type() -> ValueType {
    ValueType::String
}

/// Where documents come from, checked.
enum Source {
    /// A file or pattern, as written, and the optional file name field.
    File {
        /// File or pattern.
        file: String,
        /// See [`JsonInputConfig::storage`].
        storage: Option<crate::vfs::StorageRef>,
        /// See [`JsonInputConfig::file_name_field`].
        name_field: Option<String>,
    },
    /// A text field of incoming records.
    Field(String),
}

/// Everything the node needs at run time, prepared once.
struct Prepared {
    /// Compiled paths, one per field.
    paths: Vec<JsonPath>,
    /// Field names, one per path, for messages.
    names: Vec<String>,
    /// Typing of the text pulled out.
    typing: Typing,
}

impl NodeSpec for JsonInput {
    const TYPE: &'static str = "json_input";
    const CATEGORY: Category = Category::Input;
    const ICON: &'static str = "braces";
    type Config = JsonInputConfig;
    const DESCRIPTION: &'static str = "Pulls records out of JSON documents, read from files or from a text field of incoming records, with JSONPath queries.";
    const EXAMPLE: &'static str = r#"- id: orders
  type: json_input
  file: in/orders-*.json        # one file, or a pattern in its folder
  file_name_field: source       # optional: which file each record is from
  fields:
    - { name: id, path: "$.orders[*].id", type: integer }
    - { name: total, path: "$.orders[*].total", type: number }
    - { name: shop, path: "$.shop.name" }
"#;

    /// Checks the config and compiles every path; documents are read only
    /// when the node runs.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        let (source, prepared) = check(config)?;
        Ok(match source {
            Source::File { file, storage, .. } => Box::new(file::FileReader {
                file,
                storage,
                prepared,
            }),
            Source::Field(field) => Box::new(field::FieldReader { field, prepared }),
        })
    }
}

/// Checks the config: exactly one source, sound fields, paths that
/// compile, and the file name field only with files.
///
/// # Errors
/// The first problem, pointed at the key at fault.
fn check(c: JsonInputConfig) -> Result<(Source, Prepared), Diagnostic> {
    let root = KeyPath::root();
    let source = match (c.file, c.source_field) {
        (Some(file), None) => {
            file_read::check_file(&file)?;
            Source::File {
                file,
                storage: c.storage,
                name_field: c.file_name_field.clone(),
            }
        }
        (None, Some(field)) => {
            if field.trim().is_empty() {
                return Err(Diagnostic::error("\"source_field\" needs a field name.")
                    .at_path(root.key("source_field")));
            }
            for (key, set) in [
                ("file_name_field", c.file_name_field.is_some()),
                ("storage", c.storage.is_some()),
            ] {
                if set {
                    return Err(Diagnostic::error(format!(
                        "\"{key}\" only applies when reading a \"file\"."
                    ))
                    .at_path(root.key(key)));
                }
            }
            Source::Field(field)
        }
        (Some(_), Some(_)) => {
            return Err(
                Diagnostic::error("Set either \"file\" or \"source_field\", not both.")
                    .at_path(root.key("source_field")),
            );
        }
        (None, None) => {
            return Err(Diagnostic::error(
                "Set \"file\" to read documents from files, or \"source_field\" to read them from incoming records.",
            ));
        }
    };
    let text: Vec<TextField> = c
        .fields
        .iter()
        .map(|f| TextField {
            name: f.name.clone(),
            ty: f.ty,
            scale: f.scale,
            format: f.format.clone(),
            width: None,
        })
        .collect();
    file_read::check_fields(&text, false)?;
    let paths = compile(&c.fields)?;
    let name_field = match &source {
        Source::File { name_field, .. } => name_field.as_deref(),
        Source::Field(_) => None,
    };
    if let Some(n) = name_field {
        file_read::check_name_field(n, c.fields.iter().map(|f| f.name.as_str()))?;
    }
    let typing = Typing::new(&text, name_field)?;
    Ok((
        source,
        Prepared {
            paths,
            names: c.fields.into_iter().map(|f| f.name).collect(),
            typing,
        },
    ))
}

/// Compiles every field's path.
///
/// # Errors
/// A path that isn't valid JSONPath, pointed at `fields[i].path`.
fn compile(fields: &[JsonField]) -> Result<Vec<JsonPath>, Diagnostic> {
    fields
        .iter()
        .enumerate()
        .map(|(i, f)| {
            JsonPath::parse(&f.path).map_err(|e| {
                Diagnostic::error(format!("\"{}\" isn't a valid JSONPath query.", f.path))
                    .with_detail(format!(
                        "at character {}: {} (paths start with `$`, e.g. `$.items[*].id`)",
                        e.position(),
                        e.message()
                    ))
                    .at_path(KeyPath::root().key("fields").index(i).key("path"))
            })
        })
        .collect()
}
