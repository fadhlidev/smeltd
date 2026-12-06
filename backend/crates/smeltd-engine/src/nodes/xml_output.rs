//! `xml_output`: writes incoming records to an XML file and passes them on
//! unchanged.
//!
//! ```yaml
//! - id: save_xml
//!   type: xml_output
//!   file: out/orders.xml
//!   root_element: orders
//!   row_element: order
//!   pretty: true
//!   fields:
//!     - { name: id, attribute: true }
//!     - { name: customer, element: name }
//!     - { name: total }
//! ```

use arrow_array::{Array as _, RecordBatch};
use arrow_cast::display::{ArrayFormatter, FormatOptions};
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use super::file_write::{self, Charset, Pick, Plan, WriteOptions};
use super::text_file_output::Compression;
use crate::nodes::plan_cache::PlanCache;
use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};
use crate::types::Format;

/// Node type marker.
pub struct XmlOutput;

/// One field written into each XML row element.
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct XmlOutField {
    /// Incoming field name.
    #[schemars(extend("x-smeltd-widget" = "field"))]
    pub name: String,
    /// XML element or attribute name; defaults to `name`.
    #[serde(default)]
    pub element: Option<String>,
    /// Write as an attribute on `row_element` instead of a child element (default `false`).
    #[serde(default)]
    pub attribute: bool,
    /// Optional value format (e.g. `mask: "%d/%m/%Y"` for dates).
    #[serde(default)]
    pub format: Option<Format>,
}

/// Config of [`XmlOutput`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct XmlOutputConfig {
    /// File to write (local path or VFS URL such as `s3://...`).
    pub file: String,
    /// Optional login for remote files (`storages/<name>.yaml`).
    #[serde(default)]
    pub storage: Option<crate::vfs::StorageRef>,
    /// Root XML element name (default `"rows"`).
    #[serde(default = "default_root")]
    pub root_element: String,
    /// Per-record XML element name (default `"row"`).
    #[serde(default = "default_row")]
    pub row_element: String,
    /// Emit `<?xml version="1.0" encoding="..."?>` header (default `true`).
    #[serde(default = "yes")]
    pub xml_declaration: bool,
    /// Pretty-print with indentation and newlines (default `false`).
    #[serde(default)]
    pub pretty: bool,
    /// Emit empty `<field/>` tags for null elements (default `false`, omits nulls).
    #[serde(default)]
    pub nulls: bool,
    /// Character set of the output file (default `"UTF-8"`).
    #[serde(default = "utf8")]
    pub encoding: String,
    /// Compression of the file (`none` or `gzip`).
    #[serde(default)]
    pub compression: Compression,
    /// Fields to write, in order. Leave out for every incoming field as child elements.
    #[serde(default)]
    pub fields: Option<Vec<XmlOutField>>,
}

/// Default `root_element`.
fn default_root() -> String {
    "rows".to_owned()
}

/// Default `row_element`.
fn default_row() -> String {
    "row".to_owned()
}

/// Default `true`.
fn yes() -> bool {
    true
}

/// Default character set.
fn utf8() -> String {
    "UTF-8".to_owned()
}

impl NodeSpec for XmlOutput {
    const TYPE: &'static str = "xml_output";
    const CATEGORY: Category = Category::Output;
    const ICON: &'static str = "file-code";
    type Config = XmlOutputConfig;
    const DESCRIPTION: &'static str = "Writes incoming records to an XML file as elements and optional attributes, and passes the records on unchanged.";
    const EXAMPLE: &'static str = r#"- id: save_xml
  type: xml_output
  file: out/orders.xml
  root_element: orders
  row_element: order
  pretty: true
"#;
    const SINGLE_COPY: bool = true;

    /// Validates file path, XML element/attribute names, encoding, and fields.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        Ok(Box::new(Writer {
            spec: check(config)?,
        }))
    }
}

/// Checked field spec.
struct FieldSpec {
    /// XML tag or attribute name.
    xml_name: String,
    /// True when emitted as an attribute on `row_element`.
    attribute: bool,
}

/// Checked runtime spec.
struct Checked {
    /// Target file name.
    file: String,
    /// Optional remote storage.
    storage: Option<crate::vfs::StorageRef>,
    /// Root tag name.
    root_element: String,
    /// Row tag name.
    row_element: String,
    /// Emit XML declaration.
    xml_declaration: bool,
    /// Indented output.
    pretty: bool,
    /// Emit `<tag/>` for null elements.
    nulls: bool,
    /// Encoding label for XML declaration.
    encoding_label: String,
    /// Output charset.
    charset: Charset,
    /// Gzip compression flag.
    gzip: bool,
    /// Optional configured field picks + XML names.
    picks: Option<(Vec<Pick>, Vec<FieldSpec>)>,
}

/// Checks that `name` is a valid simple XML element/attribute name.
fn check_xml_name(name: &str, at: KeyPath) -> Result<(), Diagnostic> {
    if name.is_empty()
        || name
            .chars()
            .any(|c| c.is_whitespace() || matches!(c, '<' | '>' | '&' | '"' | '\'' | '/' | '='))
    {
        return Err(Diagnostic::error(format!("\"{name}\" is not a valid XML name.")).at_path(at));
    }
    Ok(())
}

/// Validates config.
fn check(c: XmlOutputConfig) -> Result<Checked, Diagnostic> {
    if c.file.trim().is_empty() {
        return Err(
            Diagnostic::error("\"file\" needs a file name.").at_path(KeyPath::root().key("file"))
        );
    }
    crate::vfs::check_name(&c.file, KeyPath::root().key("file"))?;
    check_xml_name(&c.root_element, KeyPath::root().key("root_element"))?;
    check_xml_name(&c.row_element, KeyPath::root().key("row_element"))?;
    let charset = Charset::parse(&c.encoding)?;
    let picks = if let Some(fields) = c.fields {
        let mut raw_picks = Vec::with_capacity(fields.len());
        let mut specs = Vec::with_capacity(fields.len());
        for (i, f) in fields.into_iter().enumerate() {
            let base = KeyPath::root().key("fields").index(i);
            let xml_name = f.element.unwrap_or_else(|| f.name.clone());
            check_xml_name(&xml_name, base.key("element"))?;
            raw_picks.push(Pick {
                name: f.name,
                key: Some(xml_name.clone()),
                format: f.format,
            });
            specs.push(FieldSpec {
                xml_name,
                attribute: f.attribute,
            });
        }
        file_write::check_fields(&raw_picks)?;
        Some((raw_picks, specs))
    } else {
        None
    };
    Ok(Checked {
        file: c.file,
        storage: c.storage,
        root_element: c.root_element,
        row_element: c.row_element,
        xml_declaration: c.xml_declaration,
        pretty: c.pretty,
        nulls: c.nulls,
        encoding_label: c.encoding,
        charset,
        gzip: c.compression == Compression::Gzip,
        picks,
    })
}

/// Runnable [`XmlOutput`].
struct Writer {
    /// Checked spec.
    spec: Checked,
}

impl Node for Writer {
    /// Streams records to the XML file and forwards every batch unchanged.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let place = io.vars.place(&self.spec.file, self.spec.storage.as_ref())?;
            let (mut sink, _) = file_write::create(
                &self.spec.file,
                &place,
                WriteOptions {
                    charset: self.spec.charset,
                    gzip: self.spec.gzip,
                    append: false,
                },
            )
            .await?;
            let mut buf = String::with_capacity(64 * 1024);
            if self.spec.xml_declaration {
                buf.push_str("<?xml version=\"1.0\" encoding=\"");
                escape_into(&self.spec.encoding_label, &mut buf);
                buf.push_str("\"?>");
                if self.spec.pretty {
                    buf.push('\n');
                }
            }
            buf.push('<');
            buf.push_str(&self.spec.root_element);
            buf.push('>');
            if self.spec.pretty {
                buf.push('\n');
            }
            sink.write(&buf).await?;

            let mut plans: PlanCache<(Plan, Vec<FieldSpec>)> = PlanCache::default();
            while let Some(batch) = io.input.recv().await {
                if batch.num_rows() > 0 {
                    let (plan, specs) = plans.get(batch.schema_ref(), |schema| {
                        let (picks, specs) = match &self.spec.picks {
                            Some((p, s)) => (
                                Some(p.as_slice()),
                                s.iter()
                                    .map(|x| FieldSpec {
                                        xml_name: x.xml_name.clone(),
                                        attribute: x.attribute,
                                    })
                                    .collect(),
                            ),
                            None => {
                                let auto = schema
                                    .fields()
                                    .iter()
                                    .map(|f| {
                                        check_xml_name(f.name(), KeyPath::root())?;
                                        Ok(FieldSpec {
                                            xml_name: f.name().clone(),
                                            attribute: false,
                                        })
                                    })
                                    .collect::<Result<Vec<_>, Diagnostic>>()?;
                                (None, auto)
                            }
                        };
                        Ok((Plan::new(picks, schema)?, specs))
                    })?;
                    write_batch(&self.spec, &batch, plan, specs, &mut buf)?;
                    sink.write(&buf).await?;
                }
                if !io.output.send(batch).await {
                    break;
                }
            }

            buf.clear();
            buf.push_str("</");
            buf.push_str(&self.spec.root_element);
            buf.push('>');
            if self.spec.pretty {
                buf.push('\n');
            }
            sink.write(&buf).await?;
            sink.finish().await
        })
    }
}

/// Formats all rows of `batch` into `buf`.
fn write_batch(
    spec: &Checked,
    batch: &RecordBatch,
    plan: &Plan,
    specs: &[FieldSpec],
    buf: &mut String,
) -> Result<(), Diagnostic> {
    buf.clear();
    let projected = plan.apply(batch)?;
    let opts = FormatOptions::default();
    let formatters: Vec<ArrayFormatter<'_>> = projected
        .columns()
        .iter()
        .map(|c| {
            ArrayFormatter::try_new(c.as_ref(), &opts).map_err(|e| {
                Diagnostic::error("Could not format a column for XML.").with_detail(e.to_string())
            })
        })
        .collect::<Result<_, _>>()?;
    for row in 0..projected.num_rows() {
        if spec.pretty {
            buf.push_str("  ");
        }
        buf.push('<');
        buf.push_str(&spec.row_element);
        for ((col, fmt), fs) in projected.columns().iter().zip(&formatters).zip(specs) {
            if fs.attribute && col.is_valid(row) {
                let val = fmt.value(row).to_string();
                buf.push(' ');
                buf.push_str(&fs.xml_name);
                buf.push_str("=\"");
                escape_into(&val, buf);
                buf.push('"');
            }
        }
        let has_elems = specs.iter().any(|s| !s.attribute);
        if !has_elems {
            buf.push_str("/>");
            if spec.pretty {
                buf.push('\n');
            }
            continue;
        }
        buf.push('>');
        if spec.pretty {
            buf.push('\n');
        }
        for ((col, fmt), fs) in projected.columns().iter().zip(&formatters).zip(specs) {
            if fs.attribute {
                continue;
            }
            if col.is_valid(row) {
                let val = fmt.value(row).to_string();
                if spec.pretty {
                    buf.push_str("    ");
                }
                buf.push('<');
                buf.push_str(&fs.xml_name);
                buf.push('>');
                escape_into(&val, buf);
                buf.push_str("</");
                buf.push_str(&fs.xml_name);
                buf.push('>');
                if spec.pretty {
                    buf.push('\n');
                }
            } else if spec.nulls {
                if spec.pretty {
                    buf.push_str("    ");
                }
                buf.push('<');
                buf.push_str(&fs.xml_name);
                buf.push_str("/>");
                if spec.pretty {
                    buf.push('\n');
                }
            }
        }
        if spec.pretty {
            buf.push_str("  ");
        }
        buf.push_str("</");
        buf.push_str(&spec.row_element);
        buf.push('>');
        if spec.pretty {
            buf.push('\n');
        }
    }
    Ok(())
}

/// Escapes XML special characters (`&`, `<`, `>`, `"`, `'`) into `out`.
fn escape_into(s: &str, out: &mut String) {
    for c in s.chars() {
        match c {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&apos;"),
            other => out.push(other),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{ArrayRef, Int64Array, StringArray};
    use serde_json::json;

    use super::*;
    use crate::nodes::file_read::tests::{temp_dir, text};
    use crate::nodes::get_data_from_xml::GetDataFromXml;
    use crate::nodes::testing::config;
    use crate::pipeline::run_detached;

    /// Writes XML with attributes, escaped elements, and nulls, then reads it back with `get_data_from_xml`.
    #[tokio::test]
    async fn writes_xml_and_round_trips() {
        let dir = temp_dir("xml-out");
        let path = dir.join("orders.xml");
        let batch = RecordBatch::try_from_iter([
            ("id", Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef),
            (
                "name",
                Arc::new(StringArray::from(vec![Some("A & <B>"), None])) as ArrayRef,
            ),
        ])
        .expect("batch");
        let node = XmlOutput::build(config(json!({
            "file": text(&path),
            "root_element": "orders",
            "row_element": "order",
            "pretty": true,
            "fields": [
                { "name": "id", "attribute": true },
                { "name": "name", "element": "title" }
            ]
        })))
        .expect("build");
        let d = run_detached(node, Some(vec![batch]), &[])
            .await
            .expect("runs");
        assert_eq!(d.rows(), 2);
        let written = std::fs::read_to_string(&path).expect("read");
        assert!(written.contains("A &amp; &lt;B&gt;"), "{written}");

        let reader = GetDataFromXml::build(config(json!({
            "file": text(&path),
            "loop_xpath": "/orders/order",
            "fields": [
                { "name": "id", "xpath": "@id", "type": "integer" },
                { "name": "title", "xpath": "title" }
            ]
        })))
        .expect("reader");
        let back = run_detached(reader, None, &[]).await.expect("reads back");
        assert_eq!(back.rows(), 2);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Validates XML element names and config options.
    #[test]
    fn checks_config() {
        assert!(XmlOutput::build(config(json!({ "file": " " }))).is_err());
        assert!(
            XmlOutput::build(config(
                json!({ "file": "a.xml", "root_element": "bad tag" })
            ))
            .is_err()
        );
        assert!(
            XmlOutput::build(config(json!({ "file": "a.xml", "row_element": "a<b" }))).is_err()
        );
        assert!(
            serde_json::from_value::<XmlOutputConfig>(json!({ "file": "a.xml", "nope": 1 }))
                .is_err()
        );
    }
}
