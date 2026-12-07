//! `xml_input_stream_stax`: emits StAX-style XML stream events
//! (`START_ELEMENT`, `ATTRIBUTE`, `CHARACTERS`, `END_ELEMENT`) with element
//! depth, XPath-like path, name, and value.
//!
//! ```yaml
//! - id: xml_stream
//!   type: xml_input_stream_stax
//!   file: data/catalog.xml
//! ```

use std::path::PathBuf;
use std::sync::Arc;

use arrow_array::builder::{Int64Builder, StringBuilder};
use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use crate::pipeline::{BATCH_ROWS, Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};

/// Node type marker.
pub struct XmlInputStreamStax;

/// Config of [`XmlInputStreamStax`].
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct XmlInputStreamStaxConfig {
    /// Path to the XML file (relative to the definition folder).
    pub file: String,
    /// Optional number of leading events to skip (default `0`).
    #[serde(default)]
    pub skip_rows: usize,
    /// Optional maximum number of events to emit.
    #[serde(default)]
    pub limit: Option<usize>,
    /// Include `ATTRIBUTE` events for element attributes (default `true`).
    #[serde(default = "default_include_attributes")]
    pub include_attributes: bool,
}

/// Default `include_attributes: true`.
fn default_include_attributes() -> bool {
    true
}

impl NodeSpec for XmlInputStreamStax {
    const TYPE: &'static str = "xml_input_stream_stax";
    const CATEGORY: Category = Category::Input;
    const ICON: &'static str = "code-xml";
    type Config = XmlInputStreamStaxConfig;
    const DESCRIPTION: &'static str = "Emits StAX-style XML events (START_ELEMENT, ATTRIBUTE, CHARACTERS, END_ELEMENT) with path, depth, and value.";
    const EXAMPLE: &'static str = r#"- id: xml_stream
  type: xml_input_stream_stax
  file: data/catalog.xml
"#;

    /// Validates non-blank `file`.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        if config.file.trim().is_empty() {
            return Err(
                Diagnostic::error("`file` must not be blank.").at_path(KeyPath::root().key("file"))
            );
        }
        Ok(Box::new(Runner { config }))
    }
}

/// One StAX-style XML event row.
struct XmlEvent {
    /// Event kind (`START_ELEMENT`, `ATTRIBUTE`, `CHARACTERS`, `END_ELEMENT`).
    kind: &'static str,
    /// 1-based line number in the XML source.
    line: i64,
    /// Element nesting depth (1 for root).
    level: i64,
    /// Slash-delimited element path (e.g. `/catalog/book`).
    path: String,
    /// Element or attribute name.
    name: Option<String>,
    /// Attribute or text value.
    value: Option<String>,
}

/// Recursively collects StAX-style events in document order.
fn walk_node(
    node: roxmltree::Node<'_, '_>,
    doc: &roxmltree::Document<'_>,
    parent_path: &str,
    level: i64,
    include_attrs: bool,
    out: &mut Vec<XmlEvent>,
) {
    if node.is_element() {
        let tag = node.tag_name().name();
        let path = format!("{parent_path}/{tag}");
        let line = i64::from(doc.text_pos_at(node.range().start).row);

        out.push(XmlEvent {
            kind: "START_ELEMENT",
            line,
            level,
            path: path.clone(),
            name: Some(tag.to_string()),
            value: None,
        });

        if include_attrs {
            for attr in node.attributes() {
                out.push(XmlEvent {
                    kind: "ATTRIBUTE",
                    line,
                    level,
                    path: path.clone(),
                    name: Some(attr.name().to_string()),
                    value: Some(attr.value().to_string()),
                });
            }
        }

        for child in node.children() {
            if child.is_text() {
                if let Some(txt) = child.text() {
                    let trimmed = txt.trim();
                    if !trimmed.is_empty() {
                        let tline = i64::from(doc.text_pos_at(child.range().start).row);
                        out.push(XmlEvent {
                            kind: "CHARACTERS",
                            line: tline,
                            level,
                            path: path.clone(),
                            name: Some(tag.to_string()),
                            value: Some(trimmed.to_string()),
                        });
                    }
                }
            } else if child.is_element() {
                walk_node(child, doc, &path, level + 1, include_attrs, out);
            }
        }

        let end_line = i64::from(doc.text_pos_at(node.range().end).row);
        out.push(XmlEvent {
            kind: "END_ELEMENT",
            line: end_line,
            level,
            path,
            name: Some(tag.to_string()),
            value: None,
        });
    }
}

/// Runnable `xml_input_stream_stax` node.
struct Runner {
    /// Validated config.
    config: XmlInputStreamStaxConfig,
}

impl Node for Runner {
    /// Parses the XML document and streams StAX event batches.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let path = PathBuf::from(io.vars.place(&self.config.file, None)?.shown());
            let xml = std::fs::read_to_string(&path).map_err(|e| {
                Diagnostic::error(format!("Cannot read \"{}\": {e}", path.display()))
            })?;
            let doc = roxmltree::Document::parse(&xml).map_err(|e| {
                Diagnostic::error(format!("Invalid XML in \"{}\": {e}", path.display()))
            })?;

            let mut events = Vec::new();
            walk_node(
                doc.root_element(),
                &doc,
                "",
                1,
                self.config.include_attributes,
                &mut events,
            );

            let slice = if self.config.skip_rows >= events.len() {
                &[][..]
            } else {
                let rem = &events[self.config.skip_rows..];
                match self.config.limit {
                    Some(lim) => &rem[..rem.len().min(lim)],
                    None => rem,
                }
            };

            let schema = Arc::new(Schema::new(vec![
                Field::new("xml_data_type_description", DataType::Utf8, false),
                Field::new("xml_location_line", DataType::Int64, false),
                Field::new("xml_element_level", DataType::Int64, false),
                Field::new("xml_path", DataType::Utf8, false),
                Field::new("xml_data_name", DataType::Utf8, true),
                Field::new("xml_data_value", DataType::Utf8, true),
            ]));

            for chunk in slice.chunks(BATCH_ROWS) {
                if io.env.cancel.is_cancelled() {
                    break;
                }
                let mut kind_b = StringBuilder::new();
                let mut line_b = Int64Builder::new();
                let mut lvl_b = Int64Builder::new();
                let mut path_b = StringBuilder::new();
                let mut name_b = StringBuilder::new();
                let mut val_b = StringBuilder::new();

                for ev in chunk {
                    kind_b.append_value(ev.kind);
                    line_b.append_value(ev.line);
                    lvl_b.append_value(ev.level);
                    path_b.append_value(&ev.path);
                    name_b.append_option(ev.name.as_deref());
                    val_b.append_option(ev.value.as_deref());
                }

                let batch = RecordBatch::try_new(
                    Arc::clone(&schema),
                    vec![
                        Arc::new(kind_b.finish()) as ArrayRef,
                        Arc::new(line_b.finish()) as ArrayRef,
                        Arc::new(lvl_b.finish()) as ArrayRef,
                        Arc::new(path_b.finish()) as ArrayRef,
                        Arc::new(name_b.finish()) as ArrayRef,
                        Arc::new(val_b.finish()) as ArrayRef,
                    ],
                )
                .map_err(|e| {
                    Diagnostic::error("Failed to build XML event batch.").with_detail(e.to_string())
                })?;
                if !io.output.send(batch).await {
                    break;
                }
            }
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::nodes::testing::{collect, config};
    use arrow_array::{Array, StringArray};
    use serde_json::json;

    #[tokio::test]
    async fn emits_stax_events_with_paths_and_attributes() {
        let dir = tempfile::tempdir().expect("tmp");
        let file = dir.path().join("books.xml");
        std::fs::write(&file, "<catalog><book id=\"1\">Rust</book></catalog>").expect("write");

        let cfg: XmlInputStreamStaxConfig = config(json!({
            "file": file.display().to_string()
        }));
        let out = collect(XmlInputStreamStax::build(cfg).expect("build"), vec![])
            .await
            .expect("run");
        let kinds = out[0]
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("kinds");
        let vals = out[0]
            .column(5)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("vals");
        let all_kinds: Vec<&str> = (0..kinds.len()).map(|i| kinds.value(i)).collect();
        assert_eq!(
            all_kinds,
            vec![
                "START_ELEMENT",
                "START_ELEMENT",
                "ATTRIBUTE",
                "CHARACTERS",
                "END_ELEMENT",
                "END_ELEMENT"
            ]
        );
        assert_eq!(vals.value(2), "1");
        assert_eq!(vals.value(3), "Rust");
    }
}
