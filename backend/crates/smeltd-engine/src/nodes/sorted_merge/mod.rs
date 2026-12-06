//! `sorted_merge`: merges records from any number of already-sorted inputs
//! into one sorted stream, holding only one batch per input in memory.
//!
//! ```yaml
//! - id: all_orders
//!   type: sorted_merge
//!   fields:
//!     - { name: created_at, order: descending }
//!     - { name: id }
//! ```
//!
//! Link any number of upstream nodes into `sorted_merge` with plain links.
//! Every input must carry the same field names and types and be sorted in
//! the order given by `fields` (ascending with nulls last by default,
//! matching `sort`): an input out of order fails the node rather than emit
//! an unsorted stream. Duplicate keys are kept; ties between inputs go in
//! link order so the output is deterministic.

mod exec;
mod layout;
mod stream;
#[cfg(test)]
mod tests;

use std::collections::HashSet;

use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use crate::nodes::sort::SortKey;
use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};

/// Node type marker.
pub struct SortedMerge;

/// Config of [`SortedMerge`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SortedMergeConfig {
    /// Sort keys the inputs are already sorted by, most significant first.
    pub fields: Vec<SortKey>,
}

impl NodeSpec for SortedMerge {
    const TYPE: &'static str = "sorted_merge";
    const CATEGORY: Category = Category::Join;
    const ICON: &'static str = "git-merge";
    type Config = SortedMergeConfig;
    const DESCRIPTION: &'static str = "Merges records from multiple already-sorted inputs into one sorted stream on the given key fields, holding one batch per input in memory.";
    const EXAMPLE: &'static str = r#"- id: all_orders
  type: sorted_merge
  fields:
    - { name: created_at, order: descending }
    - { name: id }
"#;
    // Copies would split the inputs and break the global sort order.
    const SINGLE_COPY: bool = true;
    // Each upstream link keeps its own stream so records stay ordered per input.
    const SEPARATE_INPUTS: bool = true;

    /// Checks that at least one sort key is given and each key is named once;
    /// field existence is checked against the first records.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        check(&config)?;
        Ok(Box::new(Merger {
            keys: config.fields,
        }))
    }
}

/// Rejects configs that can't merge: no keys, blank key name, or a key listed twice.
fn check(config: &SortedMergeConfig) -> Result<(), Diagnostic> {
    if config.fields.is_empty() {
        return Err(Diagnostic::error("Name at least one field to merge by.")
            .at_path(KeyPath::root().key("fields")));
    }
    let mut seen = HashSet::new();
    for (i, key) in config.fields.iter().enumerate() {
        let at = KeyPath::root().key("fields").index(i).key("name");
        if key.name.trim().is_empty() {
            return Err(Diagnostic::error("Name the field to merge by.").at_path(at));
        }
        if !seen.insert(key.name.as_str()) {
            return Err(Diagnostic::error(format!(
                "The field \"{}\" is listed twice. Merge by each field once.",
                key.name
            ))
            .at_path(at));
        }
    }
    Ok(())
}

/// Runnable [`SortedMerge`].
struct Merger {
    /// Sort keys, most significant first.
    keys: Vec<SortKey>,
}

impl Node for Merger {
    /// Merges all input streams in key order and sends the merged records.
    fn run(self: Box<Self>, io: NodeIo) -> NodeFuture {
        Box::pin(async move { exec::merge(io, &self.keys).await })
    }
}
