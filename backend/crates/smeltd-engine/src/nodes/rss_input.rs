//! `rss_input`: reads RSS 2.0 or Atom feeds from local files or HTTP(S) URLs
//! and emits one record per feed item (`title`, `link`, `description`,
//! `pub_date`, `guid`, `source`).
//!
//! ```yaml
//! - id: read_feed
//!   type: rss_input
//!   urls:
//!     - https://example.com/feed.xml
//! ```

use std::path::PathBuf;
use std::sync::Arc;

use arrow_array::builder::StringBuilder;
use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};

/// Node type marker.
pub struct RssInput;

/// Config of [`RssInput`].
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct RssInputConfig {
    /// One or more HTTP(S) feed URLs or local XML file paths.
    pub urls: Vec<String>,
    /// Optional maximum number of items to emit across all feeds.
    #[serde(default)]
    pub max_items: Option<usize>,
}

impl NodeSpec for RssInput {
    const TYPE: &'static str = "rss_input";
    const CATEGORY: Category = Category::Input;
    const ICON: &'static str = "rss";
    type Config = RssInputConfig;
    const DESCRIPTION: &'static str = "Reads RSS 2.0 or Atom feeds from HTTP(S) URLs or local files and emits one record per item.";
    const EXAMPLE: &'static str = r#"- id: read_feed
  type: rss_input
  urls:
    - https://example.com/feed.xml
"#;

    /// Validates non-empty `urls`.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        if config.urls.is_empty() {
            return Err(
                Diagnostic::error("`urls` must contain at least one feed URL or path.")
                    .at_path(KeyPath::root().key("urls")),
            );
        }
        Ok(Box::new(Runner { config }))
    }
}

/// One parsed RSS/Atom entry.
struct FeedItem {
    /// Feed item title.
    title: Option<String>,
    /// Item link URL.
    link: Option<String>,
    /// Description or summary text.
    description: Option<String>,
    /// Publication/updated timestamp string.
    pub_date: Option<String>,
    /// Unique item identifier (`guid` or Atom `id`).
    guid: Option<String>,
    /// Source URL or path this item came from.
    source: String,
}

/// Returns the trimmed text of the first child element matching `tag`.
fn child_text(parent: roxmltree::Node<'_, '_>, tag: &str) -> Option<String> {
    parent
        .children()
        .find(|n| n.is_element() && n.tag_name().name() == tag)
        .and_then(|n| n.text())
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

/// Parses RSS 2.0 `<item>` or Atom `<entry>` nodes from an XML string.
fn parse_feed(xml: &str, source: &str) -> Result<Vec<FeedItem>, Diagnostic> {
    let doc = roxmltree::Document::parse(xml)
        .map_err(|e| Diagnostic::error(format!("Invalid RSS/Atom XML from \"{source}\": {e}")))?;
    let mut items = Vec::new();
    for node in doc.descendants().filter(|n| n.is_element()) {
        let name = node.tag_name().name();
        if name == "item" {
            items.push(FeedItem {
                title: child_text(node, "title"),
                link: child_text(node, "link"),
                description: child_text(node, "description"),
                pub_date: child_text(node, "pubDate"),
                guid: child_text(node, "guid"),
                source: source.to_string(),
            });
        } else if name == "entry" {
            let link = node
                .children()
                .find(|n| n.is_element() && n.tag_name().name() == "link")
                .and_then(|n| {
                    n.attribute("href")
                        .map(String::from)
                        .or_else(|| n.text().map(String::from))
                });
            items.push(FeedItem {
                title: child_text(node, "title"),
                link,
                description: child_text(node, "summary").or_else(|| child_text(node, "content")),
                pub_date: child_text(node, "updated").or_else(|| child_text(node, "published")),
                guid: child_text(node, "id"),
                source: source.to_string(),
            });
        }
    }
    Ok(items)
}

/// Runnable `rss_input` node.
struct Runner {
    /// Validated config.
    config: RssInputConfig,
}

impl Node for Runner {
    /// Fetches/reads each feed URL or file and emits parsed items.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let client = reqwest::Client::new();
            let mut all_items = Vec::new();

            for raw in &self.config.urls {
                if io.env.cancel.is_cancelled() {
                    return Ok(());
                }
                let resolved = io.vars.place(raw, None)?.shown();
                let xml = if resolved.starts_with("http://") || resolved.starts_with("https://") {
                    client
                        .get(&resolved)
                        .send()
                        .await
                        .map_err(|e| {
                            Diagnostic::error(format!("Failed fetching feed \"{resolved}\": {e}"))
                        })?
                        .text()
                        .await
                        .map_err(|e| {
                            Diagnostic::error(format!("Failed reading feed \"{resolved}\": {e}"))
                        })?
                } else {
                    let path = PathBuf::from(&resolved);
                    std::fs::read_to_string(&path).map_err(|e| {
                        Diagnostic::error(format!("Cannot read \"{}\": {e}", path.display()))
                    })?
                };
                all_items.extend(parse_feed(&xml, &resolved)?);
            }

            if let Some(max) = self.config.max_items {
                all_items.truncate(max);
            }
            if all_items.is_empty() {
                return Ok(());
            }

            let mut titles = StringBuilder::new();
            let mut links = StringBuilder::new();
            let mut descs = StringBuilder::new();
            let mut dates = StringBuilder::new();
            let mut guids = StringBuilder::new();
            let mut srcs = StringBuilder::new();

            for item in &all_items {
                titles.append_option(item.title.as_deref());
                links.append_option(item.link.as_deref());
                descs.append_option(item.description.as_deref());
                dates.append_option(item.pub_date.as_deref());
                guids.append_option(item.guid.as_deref());
                srcs.append_value(&item.source);
            }

            let schema = Arc::new(Schema::new(vec![
                Field::new("title", DataType::Utf8, true),
                Field::new("link", DataType::Utf8, true),
                Field::new("description", DataType::Utf8, true),
                Field::new("pub_date", DataType::Utf8, true),
                Field::new("guid", DataType::Utf8, true),
                Field::new("source", DataType::Utf8, false),
            ]));
            let batch = RecordBatch::try_new(
                schema,
                vec![
                    Arc::new(titles.finish()) as ArrayRef,
                    Arc::new(links.finish()) as ArrayRef,
                    Arc::new(descs.finish()) as ArrayRef,
                    Arc::new(dates.finish()) as ArrayRef,
                    Arc::new(guids.finish()) as ArrayRef,
                    Arc::new(srcs.finish()) as ArrayRef,
                ],
            )
            .map_err(|e| {
                Diagnostic::error("Failed to build RSS batch.").with_detail(e.to_string())
            })?;
            let _ = io.output.send(batch).await;
            Ok(())
        })
    }
}
