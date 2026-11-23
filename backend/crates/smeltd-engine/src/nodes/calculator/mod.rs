//! `calculator`: appends fields computed from other fields with a fixed set
//! of operations (arithmetic, rounding, date parts, text joining).
//!
//! ```yaml
//! - id: totals
//!   type: calculator
//!   fields:
//!     - { name: total, op: mul, a: price, b: qty }
//!     - { name: tax, op: mul, a: total, value: 0.11, remove: true }
//!     - { name: tax_2, op: round, a: tax, digits: 2 }
//! ```
//!
//! A field can use the ones computed before it; `remove: true` keeps it out
//! of the output. Each op runs as one Arrow kernel over the whole batch.
//! Records dividing by 0 go down the error link (code `division_by_zero`);
//! without one the node fails. An overflow fails the node: nothing is
//! silently wrapped.

mod kernels;
mod op;
mod plan;
#[cfg(test)]
mod tests;

use std::collections::HashSet;

use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use crate::nodes::plan_cache::PlanCache;
use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};
pub use op::Op;
use plan::Plan;

/// Node type marker.
pub struct Calculator;

/// Config of [`Calculator`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct CalculatorConfig {
    /// Fields to compute, in order. Each may use the ones before it.
    pub fields: Vec<Calculation>,
}

/// One computed field.
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Calculation {
    /// Name of the new field.
    pub name: String,
    /// What to compute.
    pub op: Op,
    /// First operand: a field name.
    #[schemars(extend("x-smeltd-widget" = "field"))]
    pub a: String,
    /// Second operand as a field name, for ops that take two.
    #[serde(default)]
    #[schemars(extend("x-smeltd-widget" = "field"))]
    pub b: Option<String>,
    /// Second operand as a fixed value, instead of `b`.
    #[serde(default)]
    pub value: Option<serde_json::Value>,
    /// Digits after the point, for `round`.
    #[serde(default)]
    pub digits: Option<i8>,
    /// Computed for later fields only, not sent on.
    #[serde(default)]
    pub remove: bool,
}

/// Most digits `round` keeps: what a 64-bit float can still tell apart.
const MAX_DIGITS: i8 = 15;

impl NodeSpec for Calculator {
    const TYPE: &'static str = "calculator";
    const CATEGORY: Category = Category::Transform;
    const ICON: &'static str = "calculator";
    type Config = CalculatorConfig;
    const DESCRIPTION: &'static str = "Appends fields computed from other fields with a fixed set of operations (arithmetic, rounding, date parts, text joining).";
    const EXAMPLE: &'static str = r#"- id: totals
  type: calculator
  fields:
    - { name: total, op: mul, a: price, b: qty }
    - { name: tax, op: mul, a: total, value: 0.11, remove: true }
    - { name: tax_2, op: round, a: tax, digits: 2 }
"#;

    /// Checks everything that doesn't need the incoming fields.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        check(&config)?;
        Ok(Box::new(Calc {
            config,
            plan: PlanCache::default(),
        }))
    }
}

/// Checks a config on its own: names, operand counts, `digits`.
fn check(c: &CalculatorConfig) -> Result<(), Diagnostic> {
    let root = KeyPath::root().key("fields");
    if c.fields.is_empty() {
        return Err(Diagnostic::error("Add at least one field to compute.").at_path(root));
    }
    let mut names = HashSet::new();
    for (i, f) in c.fields.iter().enumerate() {
        let at = root.clone().index(i);
        let err = |key: &str, msg: String| Err(Diagnostic::error(msg).at_path(at.clone().key(key)));
        if f.name.trim().is_empty() {
            return err("name", "A computed field needs a name.".into());
        }
        if !names.insert(f.name.as_str()) {
            return err(
                "name",
                format!(
                    "\"{}\" is computed twice. Each field needs its own name.",
                    f.name
                ),
            );
        }
        if f.a.trim().is_empty() {
            return err("a", "\"a\" needs a field name.".into());
        }
        match (f.op.binary(), &f.b, &f.value) {
            (true, Some(_), Some(_)) => {
                return err("value", "Give either \"b\" or \"value\", not both.".into());
            }
            (true, None, None) => {
                return err(
                    "op",
                    "This op needs a second operand: \"b\" (a field) or \"value\".".into(),
                );
            }
            (true, Some(b), None) if b.trim().is_empty() => {
                return err("b", "\"b\" needs a field name.".into());
            }
            (false, Some(_), _) => {
                return err("b", "This op only uses \"a\". Remove \"b\".".into());
            }
            (false, _, Some(_)) => {
                return err("value", "This op only uses \"a\". Remove \"value\".".into());
            }
            _ => {}
        }
        match (f.op, f.digits) {
            (Op::Round, Some(d)) if !(0..=MAX_DIGITS).contains(&d) => {
                return err(
                    "digits",
                    format!("\"digits\" must be between 0 and {MAX_DIGITS}."),
                );
            }
            (Op::Round, _) | (_, None) => {}
            (_, Some(_)) => return err("digits", "\"digits\" only applies to op: round.".into()),
        }
    }
    Ok(())
}

/// Runnable [`Calculator`].
struct Calc {
    /// Checked config.
    config: CalculatorConfig,
    /// Plan for the last incoming fields. Rebuilt only when they change.
    plan: PlanCache<Plan>,
}

impl Node for Calc {
    /// Computes the fields of each batch; records dividing by 0 are rejected.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        let Calc { config, mut plan } = *self;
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
