//! `record_denormaliser`: turns key/value records into one record per group,
//! each key becoming its own field.
//!
//! ```yaml
//! - id: per_customer
//!   type: record_denormaliser
//!   group: [customer_id]
//!   key_field: attribute
//!   targets:
//!     - { name: first_name, key_value: fname, value_field: value }
//!     - { name: age, key_value: age, value_field: value, type: integer }
//!     - { name: phones, key_value: phone, value_field: value, aggregate: concat, separator: "|" }
//!   sorted: false        # true: input sorted on `group`, groups stream out
//!   memory_mb: 256       # optional, before spilling (unsorted input)
//!   temp_folder: tmp     # optional, for spill files
//! ```
//!
//! A target takes `value_field` of the group's records whose `key_field`
//! (compared as text) equals `key_value`, folded with `aggregate` (`first`
//! by default; nulls are skipped). No such record: null. The output holds
//! the group fields, then the targets; other fields are dropped. With
//! `type`, the folded value is converted, and a value that doesn't fit
//! fails the node. The grouping itself is the one of `group_by`.

mod finish;
#[cfg(test)]
mod tests;

use std::collections::HashSet;

use arrow_schema::{DataType, Schema};
use datafusion::logical_expr::{Expr, when};
use datafusion::prelude::{cast, ident, lit};
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath, ValueType};

use super::feed;
use super::group_by::{self, Grouping, Op};
use super::keys::{check_names, find};
use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};
use crate::types::{self, Format, value_type};

/// Node type marker.
pub struct RecordDenormaliser;

/// Config of [`RecordDenormaliser`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct DenormaliserConfig {
    /// Fields whose values make a group. Empty: one group for everything.
    #[serde(default)]
    #[schemars(extend("x-smeltd-widget" = "fields"))]
    pub group: Vec<String>,
    /// Field holding the key that says which target a record feeds.
    #[schemars(extend("x-smeltd-widget" = "field"))]
    pub key_field: String,
    /// New fields, one per key value.
    pub targets: Vec<Target>,
    /// Input is sorted (or grouped) on `group`: each group goes out as soon
    /// as the key changes. Otherwise groups are held until the input ends.
    #[serde(default)]
    pub sorted: bool,
    /// Memory in MiB the node may hold before spilling to temporary files.
    #[serde(default = "default_memory_mb")]
    pub memory_mb: u32,
    /// Folder for spill files, relative to the definition. Defaults to the
    /// system temporary folder.
    #[serde(default)]
    pub temp_folder: Option<String>,
}

/// One new field of [`DenormaliserConfig::targets`].
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Target {
    /// Name of the new field.
    pub name: String,
    /// Value of `key_field` (as text) whose records feed this field.
    pub key_value: String,
    /// Field whose value is taken from those records.
    #[schemars(extend("x-smeltd-widget" = "field"))]
    pub value_field: String,
    /// How several values of one group are folded. Default `first`.
    #[serde(default)]
    pub aggregate: Fold,
    /// Text between values for `concat`. Default `", "`.
    #[serde(default)]
    pub separator: Option<String>,
    /// Type of the new field. Defaults to the folded value's type.
    #[serde(rename = "type", default)]
    pub ty: Option<ValueType>,
    /// Digits after the point, for `big_number`.
    #[serde(default)]
    pub scale: Option<i8>,
    /// How values are read from or written as text, e.g. `mask: "%d/%m/%Y"`.
    #[serde(default)]
    pub format: Format,
}

/// How the values of one target within a group are folded. Nulls are
/// skipped.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum Fold {
    /// First value in arrival order.
    #[default]
    First,
    /// Last value in arrival order.
    Last,
    /// Sum of the values (numbers only). Whole numbers that overflow fail.
    Sum,
    /// Smallest value.
    Min,
    /// Largest value.
    Max,
    /// Number of values.
    Count,
    /// Values as text joined by `separator`, in arrival order.
    Concat,
}

impl Fold {
    /// The `group_by` op computing this fold.
    fn op(self) -> Op {
        match self {
            Self::First => Op::First,
            Self::Last => Op::Last,
            Self::Sum => Op::Sum,
            Self::Min => Op::Min,
            Self::Max => Op::Max,
            Self::Count => Op::Count,
            Self::Concat => Op::Concat,
        }
    }
}

/// Serde default for [`DenormaliserConfig::memory_mb`].
fn default_memory_mb() -> u32 {
    group_by::DEFAULT_MEMORY_MB
}

impl NodeSpec for RecordDenormaliser {
    const TYPE: &'static str = "record_denormaliser";
    const CATEGORY: Category = Category::Transform;
    const ICON: &'static str = "table-properties";
    type Config = DenormaliserConfig;
    const DESCRIPTION: &'static str = "Turns key/value records into one record per group: each target field takes the value of the group's records whose key field holds the target's key value. Other fields are dropped.";
    const EXAMPLE: &'static str = r#"- id: per_customer
  type: record_denormaliser
  group: [customer_id]
  key_field: attribute
  targets:
    - { name: first_name, key_value: fname, value_field: value }
    - { name: age, key_value: age, value_field: value, type: integer }
    - { name: phones, key_value: phone, value_field: value, aggregate: concat, separator: "|" }
  sorted: false     # true: input sorted on the group fields, little memory
"#;
    // Copies would each see part of a group and emit it more than once.
    const SINGLE_COPY: bool = true;

    /// Checks names, folds and types; fields are checked against the first
    /// records.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        check(&config)?;
        let memory = usize::try_from(config.memory_mb)
            .unwrap_or(usize::MAX)
            .saturating_mul(1024 * 1024);
        Ok(Box::new(Denormaliser { config, memory }))
    }
}

/// Rejects configs that can't run: blank or repeated names, no targets, a
/// separator off `concat`, `scale` off `big_number`, `format` without
/// `type`, no memory.
fn check(c: &DenormaliserConfig) -> Result<(), Diagnostic> {
    let root = KeyPath::root();
    if !c.group.is_empty() {
        check_names(&c.group, &root.clone().key("group"))?;
    }
    if c.key_field.trim().is_empty() {
        return Err(
            Diagnostic::error("\"key_field\" can't be empty.").at_path(root.key("key_field"))
        );
    }
    let targets = root.clone().key("targets");
    if c.targets.is_empty() {
        return Err(Diagnostic::error("Add at least one target.").at_path(targets));
    }
    let mut names: HashSet<&str> = c.group.iter().map(String::as_str).collect();
    for (i, t) in c.targets.iter().enumerate() {
        check_target(t, &mut names, &targets.clone().index(i))?;
    }
    if c.memory_mb == 0 {
        return Err(
            Diagnostic::error("The memory limit must be at least 1 MiB.")
                .at_path(root.key("memory_mb")),
        );
    }
    Ok(())
}

/// Checks one target at `at`; `names` holds the output names so far.
fn check_target<'a>(
    t: &'a Target,
    names: &mut HashSet<&'a str>,
    at: &KeyPath,
) -> Result<(), Diagnostic> {
    let key = |k: &str| at.clone().key(k);
    if t.name.trim().is_empty() {
        return Err(Diagnostic::error("The target needs a name.").at_path(key("name")));
    }
    if !names.insert(&t.name) {
        return Err(Diagnostic::error(format!(
            "The name \"{}\" is already used by a group field or another target.",
            t.name
        ))
        .at_path(key("name")));
    }
    if t.value_field.trim().is_empty() {
        return Err(
            Diagnostic::error("\"value_field\" can't be empty.").at_path(key("value_field"))
        );
    }
    if t.separator.is_some() && t.aggregate != Fold::Concat {
        return Err(
            Diagnostic::error("Only \"concat\" takes a separator.").at_path(key("separator"))
        );
    }
    if let Some(s) = t.scale {
        if t.ty != Some(ValueType::BigNumber) {
            return Err(
                Diagnostic::error("\"scale\" only applies with type: big_number.")
                    .at_path(key("scale")),
            );
        }
        if !(0..=i8::try_from(types::DECIMAL_PRECISION).unwrap_or(i8::MAX)).contains(&s) {
            return Err(Diagnostic::error(format!(
                "\"scale\" must be between 0 and {}.",
                types::DECIMAL_PRECISION
            ))
            .at_path(key("scale")));
        }
    }
    if t.ty.is_none() && t.format != Format::default() {
        return Err(
            Diagnostic::error("\"format\" only applies together with \"type\".")
                .at_path(key("format")),
        );
    }
    Ok(())
}

/// One fold per target, each over the value field where the key matches,
/// checked against `fields`.
///
/// # Errors
/// The key or a value field is missing, `sum` over a field that isn't a
/// number, or DataFusion can't build an expression.
fn aggregates(fields: &Schema, c: &DenormaliserConfig) -> Result<Vec<Expr>, Diagnostic> {
    find(fields, &c.key_field, KeyPath::root().key("key_field"))?;
    let key = cast(ident(&c.key_field), DataType::Utf8);
    let root = KeyPath::root().key("targets");
    c.targets
        .iter()
        .enumerate()
        .map(|(i, t)| {
            let at = root.clone().index(i);
            let index = find(fields, &t.value_field, at.clone().key("value_field"))?;
            let ty = value_type(&fields.fields()[index]);
            let op = t.aggregate.op();
            let numeric = matches!(
                ty,
                Some(ValueType::Integer | ValueType::Number | ValueType::BigNumber)
            );
            if group_by::needs_number(op) && !numeric {
                return Err(Diagnostic::error(format!(
                    "\"{}\" needs a number field; \"{}\" is not one.",
                    group_by::op_name(op),
                    t.value_field
                ))
                .at_path(at.key("value_field")));
            }
            // Records of other keys give null, which every fold skips.
            let arg = when(
                key.clone().eq(lit(t.key_value.as_str())),
                ident(&t.value_field),
            )
            .end()
            .map_err(|e| feed::failed("grouping", &e))?;
            Ok(group_by::aggregate(op, Some(arg), ty, t.separator.as_deref())?.alias(&t.name))
        })
        .collect()
}

/// Runnable [`RecordDenormaliser`].
struct Denormaliser {
    /// The checked config.
    config: DenormaliserConfig,
    /// Bytes the grouping may hold before spilling.
    memory: usize,
}

impl Node for Denormaliser {
    /// Groups everything that arrives and sends one record per group, the
    /// targets converted to their `type`.
    fn run(self: Box<Self>, io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let c = &self.config;
            let spill = c
                .temp_folder
                .as_deref()
                .map(|f| feed::spill_dir(&io, f))
                .transpose()?;
            let spec = Grouping {
                group: &c.group,
                sorted: c.sorted,
                memory: self.memory,
                spill,
            };
            group_by::group_with(io, spec, |fields| {
                Ok(group_by::Plan {
                    aggregates: aggregates(fields, c)?,
                    hidden: Vec::new(),
                    extra: None,
                    finish: finish::finisher(&c.targets),
                })
            })
            .await
        })
    }
}
