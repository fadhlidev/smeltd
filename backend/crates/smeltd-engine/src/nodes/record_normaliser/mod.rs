//! `record_normaliser`: turns groups of fields of one record into one record
//! per group, the opposite of `record_denormaliser`.
//!
//! ```yaml
//! - id: per_quarter
//!   type: record_normaliser
//!   type_field: quarter
//!   skip_empty: false      # true: no record for a group whose sources are all null
//!   groups:
//!     - value: q1
//!       fields:
//!         - { source: q1_sales, target: sales }
//!         - { source: q1_cost, target: cost }
//!     - value: q2
//!       fields:
//!         - { source: q2_sales, target: sales }
//!         - { source: q2_cost, target: cost }
//! ```
//!
//! Each incoming record becomes one record per group, in group order: the
//! fields not used as a source, then `type_field` holding the group's
//! `value`, then the targets in the order they first appear. Source fields
//! are dropped. A target a group doesn't fill is null in that group's
//! records. Sources feeding one target may differ in type only where the
//! wider type keeps every value (`integer` 32 with 64 bits, `number` 32 with
//! 64 bits, text with large text, ...); see [`widen`].

mod plan;
#[cfg(test)]
mod tests;
mod widen;

use std::collections::HashSet;

use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use crate::nodes::plan_cache::PlanCache;
use crate::pipeline::{BATCH_ROWS, Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};
use plan::Plan;

/// Node type marker.
pub struct RecordNormaliser;

/// Config of [`RecordNormaliser`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct NormaliserConfig {
    /// New text field holding the `value` of the group a record came from.
    pub type_field: String,
    /// True: make no record for a group whose source fields are all null.
    #[serde(default)]
    pub skip_empty: bool,
    /// Groups, in the order their records are sent for each incoming record.
    pub groups: Vec<Group>,
}

/// One group: the fields that make one outgoing record.
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Group {
    /// Written to `type_field` for this group's records.
    pub value: String,
    /// Incoming fields and the target field each one goes to.
    pub fields: Vec<Pair>,
}

/// One incoming field and the target it is written to.
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Pair {
    /// Incoming field; it is dropped from the output.
    #[schemars(extend("x-smeltd-widget" = "field"))]
    pub source: String,
    /// Output field the value goes to.
    pub target: String,
}

impl NodeSpec for RecordNormaliser {
    const TYPE: &'static str = "record_normaliser";
    const CATEGORY: Category = Category::Transform;
    const ICON: &'static str = "table-rows-split";
    type Config = NormaliserConfig;
    const DESCRIPTION: &'static str = "Turns groups of fields of each record into one record per group, with a field naming the group and the group's values under shared target fields.";
    const EXAMPLE: &'static str = r"- id: per_quarter
  type: record_normaliser
  type_field: quarter
  groups:
    - value: q1
      fields:
        - { source: q1_sales, target: sales }
        - { source: q1_cost, target: cost }
    - value: q2
      fields:
        - { source: q2_sales, target: sales }
        - { source: q2_cost, target: cost }
";

    /// Checks names; the sources and their types are checked per set of
    /// incoming fields.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        check(&config)?;
        Ok(Box::new(Runner { config }))
    }
}

/// Checks what doesn't depend on the incoming fields: names given, group
/// values and sources unique, targets unique within a group and apart from
/// `type_field`.
///
/// # Errors
/// The first problem, at its config path.
fn check(c: &NormaliserConfig) -> Result<(), Diagnostic> {
    let root = KeyPath::root();
    if c.type_field.trim().is_empty() {
        return Err(
            Diagnostic::error("\"type_field\" can't be empty.").at_path(root.key("type_field"))
        );
    }
    if c.groups.is_empty() {
        return Err(Diagnostic::error("Add at least one group.").at_path(root.key("groups")));
    }
    let mut values = HashSet::new();
    let mut sources = HashSet::new();
    for (i, g) in c.groups.iter().enumerate() {
        let at = root.clone().key("groups").index(i);
        if !values.insert(g.value.as_str()) {
            return Err(Diagnostic::error(format!(
                "The group value \"{}\" is used twice. Give each group its own value.",
                g.value
            ))
            .at_path(at.key("value")));
        }
        if g.fields.is_empty() {
            return Err(
                Diagnostic::error("Add at least one field to the group.").at_path(at.key("fields"))
            );
        }
        let mut targets = HashSet::new();
        for (j, p) in g.fields.iter().enumerate() {
            let at = at.clone().key("fields").index(j);
            if p.source.trim().is_empty() {
                return Err(
                    Diagnostic::error("\"source\" can't be empty.").at_path(at.key("source"))
                );
            }
            if p.target.trim().is_empty() {
                return Err(
                    Diagnostic::error("\"target\" can't be empty.").at_path(at.key("target"))
                );
            }
            if !sources.insert(p.source.as_str()) {
                return Err(Diagnostic::error(format!(
                    "The field \"{}\" is used as a source twice. Use each field once.",
                    p.source
                ))
                .at_path(at.key("source")));
            }
            if !targets.insert(p.target.as_str()) {
                return Err(Diagnostic::error(format!(
                    "The target \"{}\" is filled twice in this group.",
                    p.target
                ))
                .at_path(at.key("target")));
            }
            if p.target == c.type_field {
                return Err(Diagnostic::error(format!(
                    "The target \"{}\" has the name of \"type_field\". Pick another name.",
                    p.target
                ))
                .at_path(at.key("target")));
            }
        }
    }
    Ok(())
}

/// Targets some group leaves unfilled, each with the values of those
/// groups, for the warning sent when the node starts.
fn unfilled(c: &NormaliserConfig) -> Vec<(&str, Vec<&str>)> {
    let mut out: Vec<(&str, Vec<&str>)> = Vec::new();
    for p in c.groups.iter().flat_map(|g| &g.fields) {
        if out.iter().any(|(t, _)| *t == p.target) {
            continue;
        }
        let missing: Vec<&str> = c
            .groups
            .iter()
            .filter(|g| !g.fields.iter().any(|f| f.target == p.target))
            .map(|g| g.value.as_str())
            .collect();
        if !missing.is_empty() {
            out.push((p.target.as_str(), missing));
        }
    }
    out
}

/// Runnable [`RecordNormaliser`].
struct Runner {
    /// Checked config.
    config: NormaliserConfig,
}

impl Node for Runner {
    /// Splits each batch into one record per group and incoming record, in
    /// slices small enough that no outgoing batch passes [`BATCH_ROWS`].
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        let Runner { config } = *self;
        Box::pin(async move {
            for (target, groups) in unfilled(&config) {
                tracing::warn!(
                    step = %io.step,
                    target,
                    groups = %groups.join(", "),
                    "some groups don't fill this target; it is null in their records"
                );
            }
            let step = (BATCH_ROWS / config.groups.len()).max(1);
            let mut plan = PlanCache::default();
            while let Some(batch) = io.input.recv().await {
                let plan = plan.get(batch.schema_ref(), |s| Plan::new(&config, s))?;
                let n = batch.num_rows();
                if n == 0 {
                    if !io.output.send(plan.apply(&batch)?).await {
                        return Ok(());
                    }
                    continue;
                }
                for at in (0..n).step_by(step) {
                    let part = batch.slice(at, step.min(n - at));
                    if !io.output.send(plan.apply(&part)?).await {
                        return Ok(());
                    }
                }
            }
            Ok(())
        })
    }
}
