//! `add_xml`: encodes selected columns of each incoming record into an XML
//! fragment string stored in a new output column.
//!
//! ```yaml
//! - id: to_xml
//!   type: add_xml
//!   target_field: row_xml
//!   root_element: order
//!   fields:
//!     - { name: id, attribute: true }
//!     - { name: total }
//! ```

use std::fmt::Write as _;
use std::sync::Arc;

use arrow_array::builder::StringBuilder;
use arrow_array::{ArrayRef, RecordBatch};
use arrow_cast::display::array_value_to_string;
use arrow_schema::{DataType, Field, Schema};
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};

/// Node type marker.
pub struct AddXml;

/// One column to include in the generated XML element.
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct XmlFieldSpec {
    /// Input column name.
    pub name: String,
    /// Optional XML element/attribute name (defaults to `name`).
    #[serde(default)]
    pub element: Option<String>,
    /// Emit as an XML attribute on `root_element` instead of a child element (default `false`).
    #[serde(default)]
    pub attribute: bool,
}

/// Config of [`AddXml`].
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct AddXmlConfig {
    /// Output column name that receives the XML fragment (default `"xml"`).
    #[serde(default = "default_target_field")]
    pub target_field: String,
    /// Enclosing XML element name (default `"row"`).
    #[serde(default = "default_root_element")]
    pub root_element: String,
    /// Omit null fields instead of emitting empty elements (default `true`).
    #[serde(default = "default_omit_null")]
    pub omit_null: bool,
    /// Fields to encode; when empty, all input columns are encoded as child elements.
    #[serde(default)]
    pub fields: Vec<XmlFieldSpec>,
}

/// Default `target_field`.
fn default_target_field() -> String {
    "xml".to_string()
}

/// Default `root_element`.
fn default_root_element() -> String {
    "row".to_string()
}

/// Default `omit_null: true`.
fn default_omit_null() -> bool {
    true
}

impl NodeSpec for AddXml {
    const TYPE: &'static str = "add_xml";
    const CATEGORY: Category = Category::Transform;
    const ICON: &'static str = "code-xml";
    type Config = AddXmlConfig;
    const DESCRIPTION: &'static str =
        "Encodes selected fields of each record into an XML fragment stored in a new text column.";
    const EXAMPLE: &'static str = r#"- id: to_xml
  type: add_xml
  target_field: row_xml
  root_element: order
  fields:
    - { name: id, attribute: true }
    - { name: total }
"#;

    /// Validates non-blank `target_field` and `root_element`.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        if config.target_field.trim().is_empty() {
            return Err(Diagnostic::error("`target_field` must not be blank.")
                .at_path(KeyPath::root().key("target_field")));
        }
        if config.root_element.trim().is_empty() {
            return Err(Diagnostic::error("`root_element` must not be blank.")
                .at_path(KeyPath::root().key("root_element")));
        }
        Ok(Box::new(Runner { config }))
    }
}

/// Escapes special XML characters for text and attribute values.
fn escape_xml(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&apos;")
}

/// Runnable `add_xml` node.
struct Runner {
    /// Validated config.
    config: AddXmlConfig,
}

impl Node for Runner {
    /// Appends the encoded XML fragment column to every incoming batch.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            while let Some(batch) = io.input.recv().await {
                if io.env.cancel.is_cancelled() {
                    break;
                }
                let schema = batch.schema();
                let resolved: Vec<(usize, String, bool)> = if self.config.fields.is_empty() {
                    schema
                        .fields()
                        .iter()
                        .enumerate()
                        .map(|(i, f)| (i, f.name().clone(), false))
                        .collect()
                } else {
                    self.config
                        .fields
                        .iter()
                        .map(|spec| {
                            let idx = schema.index_of(&spec.name).map_err(|_| {
                                Diagnostic::error(format!(
                                    "Column \"{}\" not found in input.",
                                    spec.name
                                ))
                            })?;
                            let tag = spec.element.clone().unwrap_or_else(|| spec.name.clone());
                            Ok((idx, tag, spec.attribute))
                        })
                        .collect::<Result<_, Diagnostic>>()?
                };

                let mut xml_b = StringBuilder::new();
                for row in 0..batch.num_rows() {
                    let mut frag = String::new();
                    let _ = write!(frag, "<{}", self.config.root_element);
                    for (idx, tag, is_attr) in &resolved {
                        if !*is_attr {
                            continue;
                        }
                        let col = batch.column(*idx);
                        if col.is_null(row) {
                            if !self.config.omit_null {
                                let _ = write!(frag, " {tag}=\"\"");
                            }
                        } else {
                            let val = array_value_to_string(col, row).unwrap_or_default();
                            let _ = write!(frag, " {tag}=\"{}\"", escape_xml(&val));
                        }
                    }
                    frag.push('>');
                    for (idx, tag, is_attr) in &resolved {
                        if *is_attr {
                            continue;
                        }
                        let col = batch.column(*idx);
                        if col.is_null(row) {
                            if !self.config.omit_null {
                                let _ = write!(frag, "<{tag}/>");
                            }
                        } else {
                            let val = array_value_to_string(col, row).unwrap_or_default();
                            let _ = write!(frag, "<{tag}>{}</{tag}>", escape_xml(&val));
                        }
                    }
                    let _ = write!(frag, "</{}>", self.config.root_element);
                    xml_b.append_value(frag);
                }

                let mut fields: Vec<Arc<Field>> = schema.fields().iter().cloned().collect();
                fields.push(Arc::new(Field::new(
                    &self.config.target_field,
                    DataType::Utf8,
                    false,
                )));
                let mut cols = batch.columns().to_vec();
                cols.push(Arc::new(xml_b.finish()) as ArrayRef);
                let out =
                    RecordBatch::try_new(Arc::new(Schema::new(fields)), cols).map_err(|e| {
                        Diagnostic::error("Failed to append XML column.").with_detail(e.to_string())
                    })?;
                if !io.output.send(out).await {
                    break;
                }
            }
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use arrow_array::{Int64Array, StringArray};
    use serde_json::json;

    use super::*;
    use crate::nodes::testing::{collect, config};

    #[tokio::test]
    async fn encodes_attributes_and_child_elements() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![7])),
                Arc::new(StringArray::from(vec!["A & B"])),
            ],
        )
        .expect("batch");

        let cfg: AddXmlConfig = config(json!({
            "target_field": "row_xml",
            "root_element": "item",
            "fields": [
                { "name": "id", "attribute": true },
                { "name": "name", "element": "title" }
            ]
        }));
        let out = collect(AddXml::build(cfg).expect("build"), vec![batch])
            .await
            .expect("run");
        let xml = out[0]
            .column(2)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("str");
        assert_eq!(
            xml.value(0),
            "<item id=\"7\"><title>A &amp; B</title></item>"
        );
    }
}
