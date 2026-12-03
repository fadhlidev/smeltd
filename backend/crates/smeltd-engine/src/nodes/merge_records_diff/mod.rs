//! `merge_records_diff`: compares the main input (the new records) with
//! the `reference` input (the old ones) on their key fields and sends every
//! record once, flagged `identical`, `changed`, `new` or `deleted`.
//!
//! ```yaml
//! - id: customer_changes
//!   type: merge_records_diff
//!   keys: [id]                    # fields identifying a record
//!   values: [name, city]          # optional: compared fields (default: all but the keys)
//!   flag_field: flag              # optional, default `flag`
//! ```
//!
//! The link carrying the old records is marked `input: reference`; the new
//! records come on the main input. Both inputs must have the same field
//! names and types, be sorted ascending on the keys with nulls last (as
//! `sort` sorts by default), and hold each key at most once: an input out
//! of order or repeating a key fails the node rather than give a wrong
//! diff. Null keys equal null keys. Both are read like a zipper, so memory
//! holds only one batch of each side.
//!
//! A key on both sides goes out once as the main record, flagged
//! `identical` when every compared field is the same (nulls equal nulls)
//! and `changed` otherwise. A key only on the main input is `new`; one only
//! on the reference input goes out as the reference record, `deleted`.
//! Records leave in key order.

mod exec;
mod layout;
mod side;
#[cfg(test)]
mod tests;

use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use super::keys::check_names;
use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};

/// Input name of the old records.
const REFERENCE: &str = "reference";

/// Node type marker.
pub struct MergeRecordsDiff;

/// Config of [`MergeRecordsDiff`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct MergeDiffConfig {
    /// Fields identifying a record on both inputs.
    pub keys: Vec<String>,
    /// Fields compared to tell `identical` from `changed`. Defaults to
    /// every field but the keys.
    #[serde(default)]
    pub values: Option<Vec<String>>,
    /// Name of the added field holding the flag.
    #[serde(default = "default_flag_field")]
    pub flag_field: String,
}

/// Serde default for [`MergeDiffConfig::flag_field`].
fn default_flag_field() -> String {
    "flag".into()
}

impl NodeSpec for MergeRecordsDiff {
    const TYPE: &'static str = "merge_records_diff";
    const CATEGORY: Category = Category::Join;
    const ICON: &'static str = "git-compare";
    type Config = MergeDiffConfig;
    const DESCRIPTION: &'static str = "Compares the main input with the sorted `reference` input on key fields and sends every record once, flagged identical, changed, new or deleted.";
    const EXAMPLE: &'static str = r#"- id: customer_changes
  type: merge_records_diff      # the old records' link sets `input: reference`
  keys: [id]                    # both inputs sorted on these
  values: [name, city]          # optional: compared fields (default: all but the keys)
  flag_field: flag              # optional
"#;
    const INPUTS: &'static [&'static str] = &[REFERENCE];
    // Every copy would get the whole reference input and diff it again.
    const SINGLE_COPY: bool = true;

    /// Checks the key and value lists and the flag field name; fields are
    /// checked against the first records.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        check_names(&config.keys, &KeyPath::root().key("keys"))?;
        if let Some(values) = &config.values {
            check_names(values, &KeyPath::root().key("values"))?;
            if let Some((i, v)) = values
                .iter()
                .enumerate()
                .find(|(_, v)| config.keys.contains(v))
            {
                return Err(Diagnostic::error(format!(
                    "\"{v}\" is a key; keys are equal on matched records, so leave it out of \"values\"."
                ))
                .at_path(KeyPath::root().key("values").index(i)));
            }
        }
        if config.flag_field.trim().is_empty() {
            return Err(Diagnostic::error("\"flag_field\" needs a name.")
                .at_path(KeyPath::root().key("flag_field")));
        }
        Ok(Box::new(Differ { config }))
    }
}

/// Runnable [`MergeRecordsDiff`].
struct Differ {
    /// Checked config.
    config: MergeDiffConfig,
}

impl Node for Differ {
    /// Walks both inputs and sends every record, flagged.
    fn run(self: Box<Self>, io: NodeIo) -> NodeFuture {
        Box::pin(async move { exec::diff(io, &self.config).await })
    }
}
