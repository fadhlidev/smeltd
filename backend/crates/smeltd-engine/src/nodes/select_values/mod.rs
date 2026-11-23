//! `select_values`: picks, orders, renames and drops fields, and changes
//! their type. Records whose value doesn't fit a new type go down the error
//! link (code `bad_value`); without one the node fails.
//!
//! ```yaml
//! - id: tidy
//!   type: select_values
//!   fields:                       # output fields, in this order
//!     - { name: id, type: integer }
//!     - { name: born, rename: birth_date, type: date, format: { mask: "%d/%m/%Y" } }
//!     - { name: amount, type: big_number, scale: 2 }
//!   keep_rest: true               # unlisted fields follow, unchanged
//!   remove: [debug]               # never in the output
//! ```
//!
//! The plan (which column goes where, which converter) is built once per set
//! of incoming fields; a batch without conversions is passed on without
//! copying values.

mod plan;
#[cfg(test)]
mod tests;

use std::collections::HashSet;

use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath, ValueType};

use crate::nodes::plan_cache::PlanCache;
use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};
use crate::types::{self, Format};
use plan::Plan;

/// Node type marker.
pub struct SelectValues;

/// Config of [`SelectValues`].
#[derive(Debug, Default, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SelectValuesConfig {
    /// Fields to send, in order, each optionally renamed or retyped. Left out:
    /// every incoming field (minus `remove`), in incoming order.
    #[serde(default)]
    pub fields: Option<Vec<Pick>>,
    /// With `fields`: also send the unlisted incoming fields, after the listed ones.
    #[serde(default)]
    pub keep_rest: bool,
    /// Fields never sent.
    #[serde(default)]
    #[schemars(extend("x-smeltd-widget" = "fields"))]
    pub remove: Vec<String>,
}

/// One field of [`SelectValuesConfig::fields`].
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Pick {
    /// Incoming field name.
    #[schemars(extend("x-smeltd-widget" = "field"))]
    pub name: String,
    /// Name in the output. Defaults to `name`.
    #[serde(default)]
    pub rename: Option<String>,
    /// New type. Defaults to the incoming type.
    #[serde(rename = "type", default)]
    pub ty: Option<ValueType>,
    /// Digits after the point, for `big_number`.
    #[serde(default)]
    pub scale: Option<i8>,
    /// How values are read from or written as text, e.g. `mask: "%d/%m/%Y"`.
    #[serde(default)]
    pub format: Format,
}

impl Pick {
    /// Name the field gets in the output.
    fn output_name(&self) -> &str {
        self.rename.as_deref().unwrap_or(&self.name)
    }
}

impl NodeSpec for SelectValues {
    const TYPE: &'static str = "select_values";
    const CATEGORY: Category = Category::Transform;
    const ICON: &'static str = "columns-3";
    type Config = SelectValuesConfig;
    const DESCRIPTION: &'static str = "Picks, orders, renames and drops fields, and changes their type. Records whose value doesn't fit a new type go down the error link (code `bad_value`); without one the node fails.";
    const EXAMPLE: &'static str = r#"- id: tidy
  type: select_values
  fields:                       # output fields, in this order
    - { name: id, type: integer }
    - { name: born, rename: birth_date, type: date, format: { mask: "%d/%m/%Y" } }
    - { name: amount, type: big_number, scale: 2 }
  keep_rest: true               # unlisted fields follow, unchanged
  remove: [debug]               # never in the output
"#;

    /// Checks everything that doesn't need the incoming fields: names,
    /// duplicates, and that `scale` goes with `big_number`.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        check(&config)?;
        Ok(Box::new(Selector {
            config,
            plan: PlanCache::default(),
        }))
    }
}

/// Checks a config on its own; see [`SelectValues::build`].
fn check(c: &SelectValuesConfig) -> Result<(), Diagnostic> {
    let root = KeyPath::root();
    if c.keep_rest && c.fields.is_none() {
        return Err(Diagnostic::error(
            "\"keep_rest\" only applies together with \"fields\". Remove it.",
        )
        .at_path(root.key("keep_rest")));
    }
    let mut removed = HashSet::new();
    for (i, name) in c.remove.iter().enumerate() {
        let at = root.clone().key("remove").index(i);
        if name.trim().is_empty() {
            return Err(Diagnostic::error("A field name can't be empty.").at_path(at));
        }
        if !removed.insert(name.as_str()) {
            return Err(Diagnostic::error(format!("\"{name}\" is listed twice.")).at_path(at));
        }
    }
    let Some(fields) = &c.fields else {
        return Ok(());
    };
    if fields.is_empty() {
        return Err(Diagnostic::error(
            "\"fields\" needs at least one field. Leave it out to keep every field.",
        )
        .at_path(root.key("fields")));
    }
    let mut outputs = HashSet::new();
    for (i, p) in fields.iter().enumerate() {
        check_pick(
            p,
            &root.clone().key("fields").index(i),
            &removed,
            &mut outputs,
        )?;
    }
    Ok(())
}

/// Checks one picked field at `at`; `outputs` collects output names so far.
fn check_pick<'a>(
    p: &'a Pick,
    at: &KeyPath,
    removed: &HashSet<&str>,
    outputs: &mut HashSet<&'a str>,
) -> Result<(), Diagnostic> {
    if p.name.trim().is_empty() {
        return Err(
            Diagnostic::error("\"name\" needs a field name.").at_path(at.clone().key("name"))
        );
    }
    if p.rename.as_deref().is_some_and(|r| r.trim().is_empty()) {
        return Err(Diagnostic::error(
            "\"rename\" needs a field name. Remove it to keep the name.",
        )
        .at_path(at.clone().key("rename")));
    }
    if removed.contains(p.name.as_str()) {
        return Err(Diagnostic::error(format!(
            "\"{}\" is both picked and in \"remove\". Keep one.",
            p.name
        ))
        .at_path(at.clone().key("name")));
    }
    if !outputs.insert(p.output_name()) {
        let key = if p.rename.is_some() { "rename" } else { "name" };
        return Err(Diagnostic::error(format!(
            "The output already has a field \"{}\". Each output field needs its own name.",
            p.output_name()
        ))
        .at_path(at.clone().key(key)));
    }
    if let Some(s) = p.scale {
        if p.ty != Some(ValueType::BigNumber) {
            return Err(
                Diagnostic::error("\"scale\" only applies with type: big_number.")
                    .at_path(at.clone().key("scale")),
            );
        }
        if !(0..=i8::try_from(types::DECIMAL_PRECISION).unwrap_or(i8::MAX)).contains(&s) {
            return Err(Diagnostic::error(format!(
                "\"scale\" must be between 0 and {}.",
                types::DECIMAL_PRECISION
            ))
            .at_path(at.clone().key("scale")));
        }
    }
    if p.ty.is_none() && p.format != Format::default() {
        return Err(Diagnostic::error(
            "\"format\" only applies when \"type\" changes the field's type.",
        )
        .at_path(at.clone().key("format")));
    }
    Ok(())
}

/// Runnable [`SelectValues`].
struct Selector {
    /// Checked config.
    config: SelectValuesConfig,
    /// Plan for the last incoming fields. Rebuilt only when they change.
    plan: PlanCache<Plan>,
}

impl Node for Selector {
    /// Reshapes each batch with the current plan; bad values are rejected.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        let Selector { config, mut plan } = *self;
        Box::pin(async move {
            while let Some(batch) = io.input.recv().await {
                let plan = plan.get(batch.schema_ref(), |s| Plan::new(&config, s))?;
                let (out, rejected) = plan.apply(&batch)?;
                if !rejected.is_empty() && !io.output.reject(&batch, &rejected).await? {
                    break;
                }
                if out.num_rows() > 0 && !io.output.send(out).await {
                    break;
                }
            }
            Ok(())
        })
    }
}
