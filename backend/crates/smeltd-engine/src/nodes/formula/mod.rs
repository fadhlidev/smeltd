//! `formula`: appends fields computed from SQL expressions over the record's
//! fields, e.g. `price * qty`, `upper(name) || '-' || code`,
//! `CASE WHEN total > 100 THEN 'big' ELSE 'small' END`.
//!
//! ```yaml
//! - id: score
//!   type: formula
//!   fields:
//!     - { name: total, expression: "price * qty" }
//!     - { name: band, expression: "CASE WHEN total > 100 THEN 'big' ELSE 'small' END" }
//!     - { name: cents, expression: "total * 100", type: integer }
//! ```
//!
//! Expressions are parsed, type-checked and run by DataFusion (its SQL
//! expression syntax and scalar functions); smeltd adds no syntax of its own.
//! Field names keep their case, so `Price` needs no quotes. A field may use
//! the ones computed before it; `remove: true` keeps it out of the output.
//! With `type`, the result is converted like `select_values` does; records
//! whose result doesn't fit go down the error link (code `bad_value`).
//! Evaluation errors (e.g. integer division by 0) fail the node.

mod plan;
#[cfg(test)]
mod tests;

use std::collections::HashSet;

use datafusion::prelude::{SessionConfig, SessionContext};
use datafusion::sql::parser::DFParser;
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath, ValueType};

use crate::nodes::plan_cache::PlanCache;
use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};
use crate::types;
use plan::Plan;

/// Node type marker.
pub struct Formula;

/// Config of [`Formula`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct FormulaConfig {
    /// Fields to compute, in order. Each may use the ones before it.
    pub fields: Vec<FormulaField>,
}

/// One computed field.
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct FormulaField {
    /// Name of the new field.
    pub name: String,
    /// SQL expression over the record's fields.
    #[schemars(extend("x-smeltd-widget" = "expression"))]
    pub expression: String,
    /// Type to convert the result to. Defaults to the expression's type.
    #[serde(rename = "type", default)]
    pub ty: Option<ValueType>,
    /// Digits after the point, for `big_number`.
    #[serde(default)]
    pub scale: Option<i8>,
    /// Computed for later fields only, not sent on.
    #[serde(default)]
    pub remove: bool,
}

/// DataFusion option that would lower-case unquoted names (`Price` -> `price`).
const IDENT_NORMALIZATION: &str = "datafusion.sql_parser.enable_ident_normalization";

impl NodeSpec for Formula {
    const TYPE: &'static str = "formula";
    const CATEGORY: Category = Category::Scripting;
    const ICON: &'static str = "sigma";
    type Config = FormulaConfig;
    const DESCRIPTION: &'static str = "Appends fields computed from SQL expressions over the record's fields, e.g. `price * qty`, `upper(name) || '-' || code`, `CASE WHEN total > 100 THEN 'big' ELSE 'small' END`.";
    const EXAMPLE: &'static str = r#"- id: score
  type: formula
  fields:
    - { name: total, expression: "price * qty" }
    - { name: band, expression: "CASE WHEN total > 100 THEN 'big' ELSE 'small' END" }
    - { name: cents, expression: "total * 100", type: integer }
"#;

    /// Checks names and expression syntax; types are checked per set of
    /// incoming fields.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        check(&config)?;
        let session = SessionConfig::new().set_bool(IDENT_NORMALIZATION, false);
        Ok(Box::new(Runner {
            config,
            ctx: SessionContext::new_with_config(session),
            plan: PlanCache::default(),
        }))
    }
}

/// Checks a config on its own: names, `scale`, expression syntax.
fn check(c: &FormulaConfig) -> Result<(), Diagnostic> {
    let root = KeyPath::root().key("fields");
    if c.fields.is_empty() {
        return Err(Diagnostic::error("Add at least one field to compute.").at_path(root));
    }
    let mut names = HashSet::new();
    for (i, f) in c.fields.iter().enumerate() {
        let at = |key: &str| root.clone().index(i).key(key);
        if f.name.trim().is_empty() {
            return Err(Diagnostic::error("A computed field needs a name.").at_path(at("name")));
        }
        if !names.insert(f.name.as_str()) {
            return Err(Diagnostic::error(format!(
                "\"{}\" is computed twice. Each field needs its own name.",
                f.name
            ))
            .at_path(at("name")));
        }
        if f.expression.trim().is_empty() {
            return Err(
                Diagnostic::error("\"expression\" can't be empty.").at_path(at("expression"))
            );
        }
        DFParser::parse_sql_into_expr(&f.expression).map_err(|e| {
            Diagnostic::error(format!(
                "The expression of \"{}\" is not valid SQL.",
                f.name
            ))
            .with_detail(e.to_string())
            .at_path(at("expression"))
        })?;
        if let Some(s) = f.scale {
            let max = i8::try_from(types::DECIMAL_PRECISION).unwrap_or(i8::MAX);
            if f.ty != Some(ValueType::BigNumber) || !(0..=max).contains(&s) {
                return Err(Diagnostic::error(format!(
                    "\"scale\" only applies with type: big_number, between 0 and {max}."
                ))
                .at_path(at("scale")));
            }
        }
    }
    Ok(())
}

/// Runnable [`Formula`].
struct Runner {
    /// Checked config.
    config: FormulaConfig,
    /// DataFusion session: function registry and parser options.
    ctx: SessionContext,
    /// Plan for the last incoming fields. Rebuilt only when they change.
    plan: PlanCache<Plan>,
}

impl Node for Runner {
    /// Computes the fields of each batch; results not fitting `type` are rejected.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        let Runner {
            config,
            ctx,
            mut plan,
        } = *self;
        Box::pin(async move {
            while let Some(batch) = io.input.recv().await {
                let plan = plan.get(batch.schema_ref(), |s| Plan::new(&config, &ctx, s))?;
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
