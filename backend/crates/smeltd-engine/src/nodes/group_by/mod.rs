//! Grouping: one record per group of records with equal key fields, with
//! aggregates (sum, average, count, ...) computed over each group.
//!
//! - `group_by` expects input sorted (or at least grouped) on the key
//!   fields: a group ends when the key changes, goes out right away, and is
//!   forgotten. Memory stays small whatever the input size. A key seen
//!   again later starts a new group.
//! - `memory_group_by` takes any order: it keeps every group until the
//!   input ends, spilling to temporary files above `memory_mb`.
//!
//! ```yaml
//! - id: per_customer
//!   type: memory_group_by       # or group_by on sorted input
//!   group: [customer_id]        # empty or absent: one group for everything
//!   aggregates:
//!     - { name: total, op: sum, field: amount }
//!     - { name: orders, op: count_rows }
//!     - { name: items, op: concat, field: sku, separator: "|" }
//!   memory_mb: 256              # optional, before spilling
//!   temp_folder: tmp            # optional, for spill files
//! ```
//!
//! The output holds the group fields, then the aggregates; other fields
//! are dropped. Group keys compare by value; nulls form one group. The
//! aggregation itself is DataFusion's ([`run`]).

mod run;
#[cfg(test)]
mod tests;

pub(crate) use run::{Finish, Grouping, Plan, aggregate, group_with, needs_number, op_name};

use std::collections::HashSet;

use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use super::feed;
use super::keys::check_names;
use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};

/// Memory a grouping may hold before it spills, when the config doesn't say.
pub(crate) const DEFAULT_MEMORY_MB: u32 = 256;

/// Separator of `concat` when the config doesn't say.
const DEFAULT_SEPARATOR: &str = ", ";

/// Node type marker for sorted input.
pub struct GroupBy;

/// Node type marker for input in any order.
pub struct MemoryGroupBy;

/// Config of [`GroupBy`] and [`MemoryGroupBy`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct GroupConfig {
    /// Fields whose values make a group. Empty: one group for everything.
    #[serde(default)]
    #[schemars(extend("x-smeltd-widget" = "fields"))]
    pub group: Vec<String>,
    /// Values computed per group.
    pub aggregates: Vec<Aggregate>,
    /// Memory in MiB the node may hold before spilling to temporary files.
    #[serde(default = "default_memory_mb")]
    pub memory_mb: u32,
    /// Folder for spill files, relative to the definition. Defaults to the
    /// system temporary folder.
    #[serde(default)]
    pub temp_folder: Option<String>,
}

/// One computed value.
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Aggregate {
    /// New field holding the value.
    pub name: String,
    /// What to compute.
    pub op: Op,
    /// Field it is computed over; every op but `count_rows` needs one.
    #[serde(default)]
    #[schemars(extend("x-smeltd-widget" = "field"))]
    pub field: Option<String>,
    /// Text between values for `concat`. Default `", "`.
    #[serde(default)]
    pub separator: Option<String>,
}

/// Aggregate operations. Nulls are skipped by every op but `count_rows`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum Op {
    /// Sum of the values (numbers only). Whole numbers that overflow fail.
    Sum,
    /// Average of the values (numbers only).
    Average,
    /// Middle value (numbers only).
    Median,
    /// Sample standard deviation (numbers only).
    StdDev,
    /// Smallest value.
    Min,
    /// Largest value.
    Max,
    /// First value in arrival order.
    First,
    /// Last value in arrival order.
    Last,
    /// Number of values that are not null.
    Count,
    /// Number of different values that are not null.
    CountDistinct,
    /// Number of records, nulls included.
    CountRows,
    /// Values as text joined by `separator`, in arrival order.
    Concat,
}

/// Serde default for [`GroupConfig::memory_mb`].
fn default_memory_mb() -> u32 {
    DEFAULT_MEMORY_MB
}

impl NodeSpec for GroupBy {
    const TYPE: &'static str = "group_by";
    const CATEGORY: Category = Category::Statistics;
    const ICON: &'static str = "group";
    type Config = GroupConfig;
    const DESCRIPTION: &'static str = "One record per group of records with equal group fields, with aggregates (sum, average, count, ...) over each group. Expects input sorted (or grouped) on the group fields, so memory stays small whatever the input size.";
    const EXAMPLE: &'static str = r#"- id: per_customer
  type: group_by                # input sorted on the group fields
  group: [customer_id]
  aggregates:
    - { name: total, op: sum, field: amount }
    - { name: orders, op: count_rows }
"#;
    // Copies would each see part of a group and emit it more than once.
    const SINGLE_COPY: bool = true;

    /// Checks names and ops; fields are checked against the first records.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        grouper(config, true)
    }
}

impl NodeSpec for MemoryGroupBy {
    const TYPE: &'static str = "memory_group_by";
    const CATEGORY: Category = Category::Statistics;
    const ICON: &'static str = "group";
    type Config = GroupConfig;
    const DESCRIPTION: &'static str = "One record per group of records with equal group fields, with aggregates (sum, average, count, ...) over each group. Takes input in any order and holds every group until the input ends, spilling to temporary files above `memory_mb`.";
    const EXAMPLE: &'static str = r#"- id: per_customer
  type: memory_group_by
  group: [customer_id]        # empty or absent: one group for everything
  aggregates:
    - { name: total, op: sum, field: amount }
    - { name: orders, op: count_rows }
    - { name: items, op: concat, field: sku, separator: "|" }
  memory_mb: 256              # optional, before spilling
  temp_folder: tmp            # optional, for spill files
"#;
    // Copies would each hold part of a group and emit it more than once.
    const SINGLE_COPY: bool = true;

    /// Checks names and ops; fields are checked against the first records.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        grouper(config, false)
    }
}

/// Checks `config` and makes the runner; `sorted` picks the run-by-run mode.
fn grouper(config: GroupConfig, sorted: bool) -> Result<Box<dyn Node>, Diagnostic> {
    check(&config)?;
    let memory = usize::try_from(config.memory_mb)
        .unwrap_or(usize::MAX)
        .saturating_mul(1024 * 1024);
    Ok(Box::new(Grouper {
        config,
        sorted,
        memory,
    }))
}

/// Rejects configs that can't group: repeated or blank names, an op
/// without its field, a separator on another op, no memory.
fn check(config: &GroupConfig) -> Result<(), Diagnostic> {
    if !config.group.is_empty() {
        check_names(&config.group, &KeyPath::root().key("group"))?;
    }
    let root = KeyPath::root().key("aggregates");
    if config.aggregates.is_empty() {
        return Err(Diagnostic::error("Add at least one aggregate.").at_path(root));
    }
    let mut names: HashSet<&str> = config.group.iter().map(String::as_str).collect();
    for (i, a) in config.aggregates.iter().enumerate() {
        let at = |key: &str| root.clone().index(i).key(key);
        if a.name.trim().is_empty() {
            return Err(Diagnostic::error("The aggregate needs a name.").at_path(at("name")));
        }
        if !names.insert(&a.name) {
            return Err(Diagnostic::error(format!(
                "The name \"{}\" is already used by a group field or another aggregate.",
                a.name
            ))
            .at_path(at("name")));
        }
        match (a.op, &a.field) {
            (Op::CountRows, Some(_)) => {
                return Err(Diagnostic::error(
                    "\"count_rows\" counts records and takes no field. Use \"count\" to count a field's values.",
                )
                .at_path(at("field")));
            }
            (Op::CountRows, None) | (_, Some(_)) => {}
            (_, None) => {
                return Err(Diagnostic::error("Name the field to aggregate.").at_path(at("field")));
            }
        }
        if a.separator.is_some() && a.op != Op::Concat {
            return Err(
                Diagnostic::error("Only \"concat\" takes a separator.").at_path(at("separator"))
            );
        }
    }
    if config.memory_mb == 0 {
        return Err(
            Diagnostic::error("The memory limit must be at least 1 MiB.")
                .at_path(KeyPath::root().key("memory_mb")),
        );
    }
    Ok(())
}

/// Runnable [`GroupBy`] or [`MemoryGroupBy`].
struct Grouper {
    /// The checked config.
    config: GroupConfig,
    /// Groups end when the key changes (input sorted on the key).
    sorted: bool,
    /// Bytes the grouping may hold before spilling.
    memory: usize,
}

impl Node for Grouper {
    /// Groups everything that arrives and sends one record per group.
    fn run(self: Box<Self>, io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let spill = self
                .config
                .temp_folder
                .as_deref()
                .map(|f| feed::spill_dir(&io, f))
                .transpose()?;
            run::group(io, &self.config, self.sorted, self.memory, spill).await
        })
    }
}
