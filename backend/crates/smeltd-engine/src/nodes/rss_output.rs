//! `rss_output`: writes incoming records as a valid RSS 2.0 XML feed file.
//!
//! ```yaml
//! - id: write_feed
//!   type: rss_output
//!   file: out/feed.xml
//!   channel_title: Smeltd Releases
//!   channel_link: https://example.com
//!   channel_description: Latest release notes
//! ```

use std::fmt::Write as _;
use std::path::PathBuf;

use arrow_cast::display::array_value_to_string;
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};

/// Node type marker.
pub struct RssOutput;

/// Config of [`RssOutput`].
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct RssOutputConfig {
    /// Destination RSS XML file path.
    pub file: String,
    /// `<channel><title>` value.
    pub channel_title: String,
    /// `<channel><link>` value.
    pub channel_link: String,
    /// `<channel><description>` value.
    pub channel_description: String,
    /// Input column for `<item><title>` (default `"title"`).
    #[serde(default = "default_title_field")]
    pub title_field: String,
    /// Input column for `<item><link>` (default `"link"`).
    #[serde(default = "default_link_field")]
    pub link_field: String,
    /// Input column for `<item><description>` (default `"description"`).
    #[serde(default = "default_desc_field")]
    pub description_field: String,
    /// Optional input column for `<item><pubDate>`.
    #[serde(default)]
    pub pub_date_field: Option<String>,
    /// Optional input column for `<item><guid>`.
    #[serde(default)]
    pub guid_field: Option<String>,
}

/// Default `title_field`.
fn default_title_field() -> String {
    "title".to_string()
}

/// Default `link_field`.
fn default_link_field() -> String {
    "link".to_string()
}

/// Default `description_field`.
fn default_desc_field() -> String {
    "description".to_string()
}

impl NodeSpec for RssOutput {
    const TYPE: &'static str = "rss_output";
    const CATEGORY: Category = Category::Output;
    const ICON: &'static str = "rss";
    type Config = RssOutputConfig;
    const DESCRIPTION: &'static str = "Writes incoming records to an RSS 2.0 XML feed file.";
    const EXAMPLE: &'static str = r#"- id: write_feed
  type: rss_output
  file: out/feed.xml
  channel_title: Smeltd Releases
  channel_link: https://example.com
  channel_description: Latest release notes
"#;

    /// Validates non-blank `file` and channel metadata.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        if config.file.trim().is_empty() {
            return Err(
                Diagnostic::error("`file` must not be blank.").at_path(KeyPath::root().key("file"))
            );
        }
        Ok(Box::new(Runner { config }))
    }
}

/// Escapes special XML text characters.
fn escape_xml(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&apos;")
}

/// Runnable `rss_output` node.
struct Runner {
    /// Validated config.
    config: RssOutputConfig,
}

impl Node for Runner {
    /// Writes incoming records into an RSS 2.0 XML document on disk.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let path = PathBuf::from(io.vars.place(&self.config.file, None)?.shown());
            if let Some(parent) = path.parent()
                && !parent.as_os_str().is_empty()
            {
                std::fs::create_dir_all(parent).map_err(|e| {
                    Diagnostic::error(format!(
                        "Cannot create directory \"{}\": {e}",
                        parent.display()
                    ))
                })?;
            }

            let mut xml = String::new();
            xml.push_str("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n");
            xml.push_str("<rss version=\"2.0\">\n<channel>\n");
            let _ = writeln!(
                xml,
                "  <title>{}</title>",
                escape_xml(&self.config.channel_title)
            );
            let _ = writeln!(
                xml,
                "  <link>{}</link>",
                escape_xml(&self.config.channel_link)
            );
            let _ = writeln!(
                xml,
                "  <description>{}</description>",
                escape_xml(&self.config.channel_description)
            );

            while let Some(batch) = io.input.recv().await {
                if io.env.cancel.is_cancelled() {
                    break;
                }
                let schema = batch.schema();
                let title_i = schema.index_of(&self.config.title_field).ok();
                let link_i = schema.index_of(&self.config.link_field).ok();
                let desc_i = schema.index_of(&self.config.description_field).ok();
                let date_i = self
                    .config
                    .pub_date_field
                    .as_deref()
                    .and_then(|n| schema.index_of(n).ok());
                let guid_i = self
                    .config
                    .guid_field
                    .as_deref()
                    .and_then(|n| schema.index_of(n).ok());

                for row in 0..batch.num_rows() {
                    xml.push_str("  <item>\n");
                    if let Some(i) = title_i
                        && !batch.column(i).is_null(row)
                    {
                        let v = array_value_to_string(batch.column(i), row).unwrap_or_default();
                        let _ = writeln!(xml, "    <title>{}</title>", escape_xml(&v));
                    }
                    if let Some(i) = link_i
                        && !batch.column(i).is_null(row)
                    {
                        let v = array_value_to_string(batch.column(i), row).unwrap_or_default();
                        let _ = writeln!(xml, "    <link>{}</link>", escape_xml(&v));
                    }
                    if let Some(i) = desc_i
                        && !batch.column(i).is_null(row)
                    {
                        let v = array_value_to_string(batch.column(i), row).unwrap_or_default();
                        let _ = writeln!(xml, "    <description>{}</description>", escape_xml(&v));
                    }
                    if let Some(i) = date_i
                        && !batch.column(i).is_null(row)
                    {
                        let v = array_value_to_string(batch.column(i), row).unwrap_or_default();
                        let _ = writeln!(xml, "    <pubDate>{}</pubDate>", escape_xml(&v));
                    }
                    if let Some(i) = guid_i
                        && !batch.column(i).is_null(row)
                    {
                        let v = array_value_to_string(batch.column(i), row).unwrap_or_default();
                        let _ = writeln!(xml, "    <guid>{}</guid>", escape_xml(&v));
                    }
                    xml.push_str("  </item>\n");
                }
                let _ = io.output.send(batch).await;
            }

            xml.push_str("</channel>\n</rss>\n");
            std::fs::write(&path, xml).map_err(|e| {
                Diagnostic::error(format!("Cannot write \"{}\": {e}", path.display()))
            })?;
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{RecordBatch, StringArray};
    use arrow_schema::{DataType, Field, Schema};
    use serde_json::json;

    use super::*;
    use crate::nodes::rss_input::{RssInput, RssInputConfig};
    use crate::nodes::testing::{collect, config};

    #[tokio::test]
    async fn round_trips_rss_output_and_rss_input() {
        let dir = tempfile::tempdir().expect("tmp");
        let path = dir.path().join("feed.xml");
        let schema = Arc::new(Schema::new(vec![
            Field::new("title", DataType::Utf8, false),
            Field::new("link", DataType::Utf8, false),
            Field::new("description", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["Release 1.0", "Release 1.1"])),
                Arc::new(StringArray::from(vec![
                    "https://example.com/1",
                    "https://example.com/2",
                ])),
                Arc::new(StringArray::from(vec!["Initial & fast", "Bug fixes"])),
            ],
        )
        .expect("batch");

        let w_cfg: RssOutputConfig = config(json!({
            "file": path.display().to_string(),
            "channel_title": "Smeltd",
            "channel_link": "https://example.com",
            "channel_description": "Updates"
        }));
        collect(RssOutput::build(w_cfg).expect("build"), vec![batch])
            .await
            .expect("write");

        let r_cfg: RssInputConfig = config(json!({ "urls": [path.display().to_string()] }));
        let read = collect(RssInput::build(r_cfg).expect("build"), vec![])
            .await
            .expect("read");
        assert_eq!(read[0].num_rows(), 2);
        let titles = read[0]
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("titles");
        let descs = read[0]
            .column(2)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("descs");
        assert_eq!(titles.value(0), "Release 1.0");
        assert_eq!(descs.value(0), "Initial & fast");
        assert_eq!(titles.value(1), "Release 1.1");
    }
}
