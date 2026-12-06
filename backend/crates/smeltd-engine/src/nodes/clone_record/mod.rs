//! `clone_record`: clones each incoming record `N` additional times (producing
//! `1 + N` copies total), with optional clone flag and clone sequence number.
//!
//! ```yaml
//! - id: dup
//!   type: clone_record
//!   nr_clones: 2                  # or nr_clones_field: copies
//!   add_clone_flag: true          # optional boolean column (false = original)
//!   clone_flag_field: is_clone
//!   add_clone_num: true           # optional integer column (0..=N)
//!   clone_num_field: clone_num
//! ```

mod exec;
#[cfg(test)]
mod tests;

use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use crate::pipeline::Node;
use crate::registry::{Category, NodeSpec};
use exec::Cloner;

/// Node type marker.
pub struct CloneRecord;

/// Config of [`CloneRecord`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct CloneRecordConfig {
    /// Fixed number of clones to create per incoming record (`0` emits only the original).
    /// Give either `nr_clones` or `nr_clones_field`, not both.
    #[serde(default)]
    pub nr_clones: Option<usize>,
    /// Incoming integer field giving the number of clones per record.
    /// Give either `nr_clones` or `nr_clones_field`, not both.
    #[serde(default)]
    #[schemars(extend("x-smeltd-widget" = "field"))]
    pub nr_clones_field: Option<String>,
    /// Append a boolean column (`false` for the original, `true` for clones).
    #[serde(default)]
    pub add_clone_flag: bool,
    /// Name of the boolean clone flag column (default `"is_clone"`).
    #[serde(default = "default_flag_field")]
    pub clone_flag_field: String,
    /// Append an integer column (`0` for the original, `1..=N` for clones).
    #[serde(default)]
    pub add_clone_num: bool,
    /// Name of the integer clone number column (default `"clone_num"`).
    #[serde(default = "default_num_field")]
    pub clone_num_field: String,
}

/// Default `clone_flag_field`.
fn default_flag_field() -> String {
    "is_clone".to_owned()
}

/// Default `clone_num_field`.
fn default_num_field() -> String {
    "clone_num".to_owned()
}

impl NodeSpec for CloneRecord {
    const TYPE: &'static str = "clone_record";
    const CATEGORY: Category = Category::Utility;
    const ICON: &'static str = "copy-plus";
    type Config = CloneRecordConfig;
    const DESCRIPTION: &'static str = "Clones each incoming record N additional times with optional clone flag and index columns.";
    const EXAMPLE: &'static str = r#"- id: dup
  type: clone_record
  nr_clones: 2
  add_clone_flag: true
  add_clone_num: true
"#;

    /// Validates clone count source and optional flag/num column names.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        Ok(Box::new(Cloner::new(check(config)?)))
    }
}

/// How the clone count per record is determined.
pub(super) enum CloneCount {
    /// Fixed count for every record.
    Fixed(usize),
    /// Dynamic count read from an incoming integer field.
    Field(String),
}

/// Validated configuration passed to [`Cloner`].
pub(super) struct Checked {
    /// Clone count source.
    pub count: CloneCount,
    /// Optional boolean clone flag field name.
    pub clone_flag_field: Option<String>,
    /// Optional integer clone number field name.
    pub clone_num_field: Option<String>,
}

/// Validates `config`.
///
/// # Errors
/// Both or neither of `nr_clones`/`nr_clones_field`, blank field names, or
/// colliding `clone_flag_field` and `clone_num_field`.
fn check(config: CloneRecordConfig) -> Result<Checked, Diagnostic> {
    let count = match (config.nr_clones, config.nr_clones_field) {
        (Some(_), Some(_)) => {
            return Err(
                Diagnostic::error("Give \"nr_clones\" or \"nr_clones_field\", not both.")
                    .at_path(KeyPath::root().key("nr_clones_field")),
            );
        }
        (None, None) => {
            return Err(
                Diagnostic::error("Give either \"nr_clones\" or \"nr_clones_field\".")
                    .at_path(KeyPath::root().key("nr_clones")),
            );
        }
        (Some(n), None) => CloneCount::Fixed(n),
        (None, Some(f)) => {
            if f.trim().is_empty() {
                return Err(Diagnostic::error("\"nr_clones_field\" can't be empty.")
                    .at_path(KeyPath::root().key("nr_clones_field")));
            }
            CloneCount::Field(f)
        }
    };
    let clone_flag_field = if config.add_clone_flag {
        if config.clone_flag_field.trim().is_empty() {
            return Err(Diagnostic::error("\"clone_flag_field\" can't be empty.")
                .at_path(KeyPath::root().key("clone_flag_field")));
        }
        Some(config.clone_flag_field)
    } else {
        None
    };
    let clone_num_field = if config.add_clone_num {
        if config.clone_num_field.trim().is_empty() {
            return Err(Diagnostic::error("\"clone_num_field\" can't be empty.")
                .at_path(KeyPath::root().key("clone_num_field")));
        }
        Some(config.clone_num_field)
    } else {
        None
    };
    if let (Some(f), Some(n)) = (&clone_flag_field, &clone_num_field)
        && f == n
    {
        return Err(Diagnostic::error(
            "\"clone_flag_field\" and \"clone_num_field\" must have different names.",
        )
        .at_path(KeyPath::root().key("clone_num_field")));
    }
    Ok(Checked {
        count,
        clone_flag_field,
        clone_num_field,
    })
}
