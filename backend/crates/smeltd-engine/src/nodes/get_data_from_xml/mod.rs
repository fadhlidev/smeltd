//! `get_data_from_xml`: reads records from XML files or an incoming stream
//! field using XPath expressions.
//!
//! ```yaml
//! - id: parse_orders
//!   type: get_data_from_xml
//!   file: in/orders.xml
//!   loop_xpath: /orders/order
//!   fields:
//!     - { name: id, xpath: "@id", type: integer }
//!     - { name: customer, xpath: "customer/name" }
//!     - { name: total, xpath: "total", type: number }
//! ```

mod exec;
#[cfg(test)]
mod tests;
mod xpath;

use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath, ValueType};

use super::file_read::{self, TextField, Typing};
use crate::pipeline::Node;
use crate::registry::{Category, NodeSpec};
use crate::types::Format;
use exec::XmlReader;
use xpath::XPath;

/// Node type marker.
pub struct GetDataFromXml;

/// One field extracted from each matched XML node.
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct XmlField {
    /// Output field name.
    pub name: String,
    /// XPath expression evaluated relative to each `loop_xpath` node
    /// (e.g. `"@id"`, `"customer/name"`, `"../@batch"`).
    pub xpath: String,
    /// Field type (default `string`).
    #[serde(rename = "type", default = "string_type")]
    pub ty: ValueType,
    /// Digits after the decimal point for `big_number`.
    #[serde(default)]
    pub scale: Option<i8>,
    /// Value format (e.g. `mask: "%d/%m/%Y"` for dates).
    #[serde(default)]
    pub format: Format,
}

/// Default field type.
fn string_type() -> ValueType {
    ValueType::String
}

/// Default `true`.
fn yes() -> bool {
    true
}

/// Config of [`GetDataFromXml`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct GetDataFromXmlConfig {
    /// XML file or glob pattern to read (mutually exclusive with `source_field`).
    /// Supports `.gz`, `.zip!`, and remote VFS URLs.
    #[serde(default)]
    pub file: Option<String>,
    /// Login for remote files (`s3://`, `gs://`, `azblob://`, `ftp://`,
    /// `sftp://`, `http://`): name of a file in `storages/`.
    #[serde(default)]
    pub storage: Option<crate::vfs::StorageRef>,
    /// Incoming text field holding XML documents (mutually exclusive with `file`).
    #[serde(default)]
    #[schemars(extend("x-smeltd-widget" = "field"))]
    pub source_field: Option<String>,
    /// Optional extra text field holding the source file path (file mode only).
    #[serde(default)]
    pub file_name_field: Option<String>,
    /// XPath selecting each repeating XML node to become a record (e.g. `"/orders/order"` or `"//item"`).
    pub loop_xpath: String,
    /// Fields extracted from each matched node.
    pub fields: Vec<XmlField>,
    /// Match element local names ignoring XML namespace prefixes (default `true`).
    #[serde(default = "yes")]
    pub ignore_namespaces: bool,
    /// In `source_field` mode, keep records whose XML matches 0 nodes with null
    /// extracted fields (default `true`).
    #[serde(default = "yes")]
    pub outer: bool,
}

impl NodeSpec for GetDataFromXml {
    const TYPE: &'static str = "get_data_from_xml";
    const CATEGORY: Category = Category::Input;
    const ICON: &'static str = "file-code";
    type Config = GetDataFromXmlConfig;
    const DESCRIPTION: &'static str =
        "Parses XML from files or a stream field using XPath expressions and emits typed records.";
    const EXAMPLE: &'static str = r#"- id: parse_orders
  type: get_data_from_xml
  file: in/orders.xml
  loop_xpath: /orders/order
  fields:
    - { name: id, xpath: "@id", type: integer }
    - { name: customer, xpath: "customer/name" }
    - { name: total, xpath: "total", type: number }
"#;

    /// Validates source, XPaths, and field definitions.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        Ok(Box::new(XmlReader::new(check(config)?)))
    }
}

/// Source of XML documents.
enum Source {
    /// Read from file(s).
    File {
        /// File or glob pattern.
        file: String,
        /// Optional remote storage.
        storage: Option<crate::vfs::StorageRef>,
        /// Optional source file name column.
        name_field: Option<String>,
    },
    /// Read from incoming stream field.
    Field(String),
}

/// Checked runtime spec.
struct Checked {
    /// File or field source.
    source: Source,
    /// Compiled loop XPath.
    loop_xpath: XPath,
    /// Compiled field XPaths.
    field_xpaths: Vec<XPath>,
    /// Typing for extracted fields.
    typing: Typing,
    /// Ignore XML namespaces when matching element names.
    ignore_namespaces: bool,
    /// Keep unmatched parent rows in `source_field` mode.
    outer: bool,
}

/// Validates config and compiles all XPath expressions.
fn check(c: GetDataFromXmlConfig) -> Result<Checked, Diagnostic> {
    let source = match (c.file, c.source_field) {
        (Some(_), Some(_)) => {
            return Err(
                Diagnostic::error("Set either \"file\" or \"source_field\", not both.")
                    .at_path(KeyPath::root().key("source_field")),
            );
        }
        (None, None) => {
            return Err(Diagnostic::error("Set \"file\" or \"source_field\".")
                .at_path(KeyPath::root().key("file")));
        }
        (Some(file), None) => {
            file_read::check_file(&file)?;
            if let Some(ref nf) = c.file_name_field {
                file_read::check_name_field(nf, c.fields.iter().map(|f| f.name.as_str()))?;
            }
            Source::File {
                file,
                storage: c.storage,
                name_field: c.file_name_field,
            }
        }
        (None, Some(field)) => {
            if field.trim().is_empty() {
                return Err(Diagnostic::error("\"source_field\" can't be empty.")
                    .at_path(KeyPath::root().key("source_field")));
            }
            if c.file_name_field.is_some() {
                return Err(Diagnostic::error(
                    "\"file_name_field\" can only be used with \"file\".",
                )
                .at_path(KeyPath::root().key("file_name_field")));
            }
            Source::Field(field)
        }
    };
    let loop_xpath =
        XPath::parse(&c.loop_xpath).map_err(|d| d.at_path(KeyPath::root().key("loop_xpath")))?;
    if c.fields.is_empty() {
        return Err(
            Diagnostic::error("List at least one field under \"fields\".")
                .at_path(KeyPath::root().key("fields")),
        );
    }
    let mut field_xpaths = Vec::with_capacity(c.fields.len());
    let mut text_fields = Vec::with_capacity(c.fields.len());
    for (i, f) in c.fields.into_iter().enumerate() {
        let base = KeyPath::root().key("fields").index(i);
        let xp = XPath::parse(&f.xpath).map_err(|d| d.at_path(base.key("xpath")))?;
        field_xpaths.push(xp);
        text_fields.push(TextField {
            name: f.name,
            ty: f.ty,
            scale: f.scale,
            format: f.format,
            width: None,
        });
    }
    file_read::check_fields(&text_fields, false)?;
    let origin = match &source {
        Source::File { name_field, .. } => name_field.as_deref(),
        Source::Field(_) => None,
    };
    let typing = Typing::new(&text_fields, origin)?;
    Ok(Checked {
        source,
        loop_xpath,
        field_xpaths,
        typing,
        ignore_namespaces: c.ignore_namespaces,
        outer: c.outer,
    })
}
