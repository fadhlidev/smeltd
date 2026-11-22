//! `merge_join`: joins two inputs sorted on their key fields, record by
//! record, like a zipper. Memory holds only the records of the current key
//! (spilling above `memory_mb`), so inputs of any size join.
//!
//! ```yaml
//! - id: orders_customers
//!   type: merge_join
//!   left_keys: [customer_id]      # fields of the `left` input
//!   right_keys: [id]              # fields of the `right` input, same count and types
//!   join: inner                   # inner (default), left, right or full
//!   right_prefix: "c_"            # optional: renames every right field
//!   memory_mb: 256                # optional
//!   temp_folder: tmp              # optional, for spill files
//! ```
//!
//! Links pick a side with `input: left` or `input: right`. Both inputs must
//! be sorted ascending on their keys with nulls last, as `sort` sorts by
//! default; an input found out of order fails the node rather than give a
//! wrong join. Null keys match nothing. The output holds the left fields,
//! then the right ones; a right field named like a left one needs
//! `right_prefix`. `left`/`right`/`full` keep unmatched records of that
//! side with the other side's fields null. When one input has no records
//! at all its fields are unknown: an outer join then sends the other
//! side's records as they are, an inner join sends nothing.
//!
//! One node feeding both inputs can stall the join when the two streams
//! run far apart (a link fills up while the join waits on the other one);
//! feed each input from its own branch, or sort each side.

mod exec;
mod order;
#[cfg(test)]
mod tests;

use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use super::feed;
use super::keys::check_names;
use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};

/// Memory the join may hold before it spills, when the config doesn't say.
const DEFAULT_MEMORY_MB: u32 = 256;

/// Input name of the left side.
const LEFT: &str = "left";
/// Input name of the right side.
const RIGHT: &str = "right";

/// Node type marker.
pub struct MergeJoin;

/// Which unmatched records are kept.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum Join {
    /// Only records with a match on the other side.
    #[default]
    Inner,
    /// Every left record; right fields null when unmatched.
    Left,
    /// Every right record; left fields null when unmatched.
    Right,
    /// Every record of both sides.
    Full,
}

/// Config of [`MergeJoin`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct MergeJoinConfig {
    /// Key fields of the left input.
    pub left_keys: Vec<String>,
    /// Key fields of the right input, matched in order with `left_keys`.
    pub right_keys: Vec<String>,
    /// Which unmatched records are kept.
    #[serde(default)]
    pub join: Join,
    /// Put in front of every right field name, to keep names apart.
    #[serde(default)]
    pub right_prefix: Option<String>,
    /// Memory in MiB the node may hold before spilling to temporary files.
    #[serde(default = "default_memory_mb")]
    pub memory_mb: u32,
    /// Folder for spill files, relative to the definition. Defaults to the
    /// system temporary folder.
    #[serde(default)]
    pub temp_folder: Option<String>,
}

/// Serde default for [`MergeJoinConfig::memory_mb`].
fn default_memory_mb() -> u32 {
    DEFAULT_MEMORY_MB
}

impl NodeSpec for MergeJoin {
    const TYPE: &'static str = "merge_join";
    const CATEGORY: Category = Category::Join;
    const ICON: &'static str = "combine";
    type Config = MergeJoinConfig;
    const DESCRIPTION: &'static str = "Joins two inputs sorted on their key fields, record by record, like a zipper. Memory holds only the records of the current key (spilling above `memory_mb`), so inputs of any size join.";
    const EXAMPLE: &'static str = r#"- id: orders_customers
  type: merge_join
  left_keys: [customer_id]      # fields of the `left` input
  right_keys: [id]              # fields of the `right` input, same count and types
  join: inner                   # inner (default), left, right or full
  right_prefix: "c_"            # optional: renames every right field
  memory_mb: 256                # optional
  temp_folder: tmp              # optional, for spill files
"#;
    const INPUTS: &'static [&'static str] = &[LEFT, RIGHT];
    // Every copy would get both whole inputs and join them all again.
    const SINGLE_COPY: bool = true;

    /// Checks the key lists and the memory limit; fields are checked
    /// against the first records of each side.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        check_names(&config.left_keys, &KeyPath::root().key("left_keys"))?;
        check_names(&config.right_keys, &KeyPath::root().key("right_keys"))?;
        if config.left_keys.len() != config.right_keys.len() {
            return Err(Diagnostic::error(format!(
                "Give as many right keys as left keys ({}); they are matched in order.",
                config.left_keys.len()
            ))
            .at_path(KeyPath::root().key("right_keys")));
        }
        if config.memory_mb == 0 {
            return Err(
                Diagnostic::error("The memory limit must be at least 1 MiB.")
                    .at_path(KeyPath::root().key("memory_mb")),
            );
        }
        let memory = usize::try_from(config.memory_mb)
            .unwrap_or(usize::MAX)
            .saturating_mul(1024 * 1024);
        Ok(Box::new(Joiner { config, memory }))
    }
}

/// Runnable [`MergeJoin`].
struct Joiner {
    /// The checked config.
    config: MergeJoinConfig,
    /// Bytes the join may hold before spilling.
    memory: usize,
}

impl Node for Joiner {
    /// Joins everything from both inputs and sends the joined records.
    fn run(self: Box<Self>, io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let spill = self
                .config
                .temp_folder
                .as_deref()
                .map(|f| feed::spill_dir(&io, f))
                .transpose()?;
            exec::join(io, &self.config, self.memory, spill).await
        })
    }
}
