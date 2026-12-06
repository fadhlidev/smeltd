//! `analytic_query`: computes window values (`lead`, `lag`, `first`, `last`)
//! over a sorted (or grouped) record stream, partitioned by `group`.
//!
//! ```yaml
//! - id: prev_next
//!   type: analytic_query
//!   group: [customer_id]          # optional; empty = whole stream is one group
//!   queries:
//!     - { name: prev_amount, subject: amount, op: lag, offset: 1 }
//!     - { name: next_amount, subject: amount, op: lead, offset: 1 }
//!     - { name: first_day, subject: day, op: first }
//!     - { name: last_day, subject: day, op: last }
//! ```
//!
//! Input must be sorted (or grouped) by `group` so contiguous equal keys form
//! one partition; each partition is flushed as soon as the key changes.

mod exec;
#[cfg(test)]
mod tests;

use std::collections::HashSet;

use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use super::keys::check_names;
use crate::pipeline::Node;
use crate::registry::{Category, NodeSpec};
use exec::Runner;

/// Node type marker.
pub struct AnalyticQuery;

/// Analytic window operation computed within each partition.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum AnalyticOp {
    /// Value `offset` rows ahead in the partition (`null` past the end).
    Lead,
    /// Value `offset` rows behind in the partition (`null` before the start).
    Lag,
    /// First value in the partition.
    First,
    /// Last value in the partition.
    Last,
}

/// One analytic output column.
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct AnalyticField {
    /// Name of the output column to append.
    pub name: String,
    /// Incoming column whose values are referenced.
    #[schemars(extend("x-smeltd-widget" = "field"))]
    pub subject: String,
    /// Analytic operation (`lead`, `lag`, `first`, `last`).
    pub op: AnalyticOp,
    /// Row offset for `lead` and `lag` (default `1`, must be ≥ 1).
    #[serde(default = "default_offset")]
    pub offset: usize,
}

/// Default `offset` for `lead` and `lag`.
fn default_offset() -> usize {
    1
}

/// Config of [`AnalyticQuery`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct AnalyticQueryConfig {
    /// Partition key fields (input must be grouped/sorted by these). Empty
    /// treats the whole stream as a single partition.
    #[serde(default)]
    #[schemars(extend("x-smeltd-widget" = "fields"))]
    pub group: Vec<String>,
    /// Analytic values to compute and append to each record.
    pub queries: Vec<AnalyticField>,
}

impl NodeSpec for AnalyticQuery {
    const TYPE: &'static str = "analytic_query";
    const CATEGORY: Category = Category::Statistics;
    const ICON: &'static str = "trending-up";
    const SINGLE_COPY: bool = true;
    type Config = AnalyticQueryConfig;
    const DESCRIPTION: &'static str =
        "Computes LEAD, LAG, FIRST, and LAST analytic values over a sorted stream.";
    const EXAMPLE: &'static str = r#"- id: prev_next
  type: analytic_query
  group: [customer_id]
  queries:
    - { name: prev_amount, subject: amount, op: lag, offset: 1 }
    - { name: next_amount, subject: amount, op: lead, offset: 1 }
    - { name: first_day, subject: day, op: first }
    - { name: last_day, subject: day, op: last }
"#;

    /// Validates group fields, query names, subjects, and offsets.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        Ok(Box::new(Runner::new(check(config)?)))
    }
}

/// Validated configuration passed to [`Runner`].
pub(super) struct Checked {
    /// Partition key fields.
    pub group: Vec<String>,
    /// Analytic column definitions.
    pub queries: Vec<AnalyticField>,
}

/// Validates `config`.
///
/// # Errors
/// Invalid group names, empty `queries`, blank/duplicate query names, blank
/// subjects, or zero `offset` on `lead`/`lag`.
fn check(config: AnalyticQueryConfig) -> Result<Checked, Diagnostic> {
    if !config.group.is_empty() {
        check_names(&config.group, &KeyPath::root().key("group"))?;
    }
    if config.queries.is_empty() {
        return Err(
            Diagnostic::error("\"queries\" needs at least one analytic field.")
                .at_path(KeyPath::root().key("queries")),
        );
    }
    let mut seen = HashSet::with_capacity(config.queries.len());
    for (i, q) in config.queries.iter().enumerate() {
        let at = KeyPath::root().key("queries").index(i);
        if q.name.trim().is_empty() {
            return Err(Diagnostic::error("Query \"name\" can't be empty.").at_path(at.key("name")));
        }
        if !seen.insert(q.name.clone()) {
            return Err(
                Diagnostic::error(format!("Output field \"{}\" is listed twice.", q.name))
                    .at_path(at.key("name")),
            );
        }
        if q.subject.trim().is_empty() {
            return Err(
                Diagnostic::error("Query \"subject\" can't be empty.").at_path(at.key("subject"))
            );
        }
        if matches!(q.op, AnalyticOp::Lead | AnalyticOp::Lag) && q.offset == 0 {
            return Err(
                Diagnostic::error("\"offset\" must be at least 1 for lead/lag.")
                    .at_path(at.key("offset")),
            );
        }
    }
    Ok(Checked {
        group: config.group,
        queries: config.queries,
    })
}
