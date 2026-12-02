//! `split_field_to_records`: splits one text field by a separator and makes
//! one record per part.
//!
//! ```yaml
//! - id: split_tags
//!   type: split_field_to_records
//!   field: tags
//!   separator: ";"
//!   regex: false          # true: the separator is a regular expression
//!   target: tag           # optional; left out, the parts replace `field`
//!   index_field: tag_no   # optional; position of the part, from 1
//!   skip_empty: false     # true: empty parts make no record
//! ```
//!
//! Every incoming record makes at least one record, so none is lost: a null
//! field gives one record with a null part (and a null index), an empty
//! text one record with an empty part. With `skip_empty`, a value whose
//! parts are all empty gives one record with a null part. The other fields
//! are copied to each part's record.

mod plan;
#[cfg(test)]
mod tests;

use regex::Regex;
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use crate::nodes::plan_cache::PlanCache;
use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};
use plan::{Plan, Splitter};

/// Node type marker.
pub struct SplitFieldToRecords;

/// Config of [`SplitFieldToRecords`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SplitToRecordsConfig {
    /// Text field to split.
    #[schemars(extend("x-smeltd-widget" = "field"))]
    pub field: String,
    /// Text between parts, or a regular expression when `regex` is true.
    pub separator: String,
    /// True: `separator` is a regular expression.
    #[serde(default)]
    pub regex: bool,
    /// New text field for the part, next to the incoming ones. Left out,
    /// the part replaces `field` where it stands.
    #[serde(default)]
    pub target: Option<String>,
    /// New integer field holding the position of the part, from 1.
    #[serde(default)]
    pub index_field: Option<String>,
    /// True: empty parts make no record.
    #[serde(default)]
    pub skip_empty: bool,
}

impl NodeSpec for SplitFieldToRecords {
    const TYPE: &'static str = "split_field_to_records";
    const CATEGORY: Category = Category::Transform;
    const ICON: &'static str = "list-tree";
    type Config = SplitToRecordsConfig;
    const DESCRIPTION: &'static str = "Splits one text field by a separator and makes one record per part, copying the other fields.";
    const EXAMPLE: &'static str = r#"- id: split_tags
  type: split_field_to_records
  field: tags
  separator: ";"
  target: tag          # optional; left out, the parts replace "tags"
  index_field: tag_no  # optional; position of the part, from 1
"#;

    /// Checks names and compiles the separator; the field and name clashes
    /// are checked per set of incoming fields.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        let splitter = check(&config)?;
        Ok(Box::new(Runner { config, splitter }))
    }
}

/// Checks what doesn't depend on the incoming fields and builds the
/// splitter.
///
/// # Errors
/// An empty name or separator, a bad pattern, or `index_field` named like
/// the part's field.
fn check(c: &SplitToRecordsConfig) -> Result<Splitter, Diagnostic> {
    let root = KeyPath::root();
    if c.field.trim().is_empty() {
        return Err(Diagnostic::error("\"field\" can't be empty.").at_path(root.key("field")));
    }
    if c.separator.is_empty() {
        return Err(
            Diagnostic::error("\"separator\" can't be empty.").at_path(root.key("separator"))
        );
    }
    for (key, name) in [("target", &c.target), ("index_field", &c.index_field)] {
        if name.as_ref().is_some_and(|n| n.trim().is_empty()) {
            return Err(Diagnostic::error(format!(
                "\"{key}\" can't be empty. Leave it out instead."
            ))
            .at_path(root.key(key)));
        }
    }
    let part = c.target.as_deref().unwrap_or(&c.field);
    if c.index_field.as_deref() == Some(part) {
        return Err(Diagnostic::error(format!(
            "\"index_field\" has the name of the part's field \"{part}\". Pick another name."
        ))
        .at_path(root.key("index_field")));
    }
    if !c.regex {
        return Ok(Splitter::Text(c.separator.clone()));
    }
    let re = Regex::new(&c.separator).map_err(|e| {
        Diagnostic::error("\"separator\" is not a valid pattern.")
            .with_detail(e.to_string())
            .at_path(root.clone().key("separator"))
    })?;
    if re.is_match("") {
        return Err(Diagnostic::error(
            "\"separator\" matches empty text, so it would split between every character.",
        )
        .at_path(root.key("separator")));
    }
    Ok(Splitter::Pattern(re))
}

/// Runnable [`SplitFieldToRecords`].
struct Runner {
    /// Checked config.
    config: SplitToRecordsConfig,
    /// Compiled separator.
    splitter: Splitter,
}

impl Node for Runner {
    /// Splits each batch, sending the records in batches of at most
    /// [`BATCH_ROWS`](crate::pipeline::BATCH_ROWS).
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        let Runner { config, splitter } = *self;
        Box::pin(async move {
            let mut plan = PlanCache::default();
            while let Some(batch) = io.input.recv().await {
                let plan = plan.get(batch.schema_ref(), |s| Plan::new(&config, s))?;
                for out in plan.apply(&batch, &splitter, config.skip_empty)? {
                    if !io.output.send(out).await {
                        return Ok(());
                    }
                }
            }
            Ok(())
        })
    }
}
