//! `number_range`: puts the value of a number field into a named range and
//! writes the range's label to a new text field.
//!
//! ```yaml
//! - id: size
//!   type: number_range
//!   field: amount
//!   target: size_class
//!   ranges:
//!     - { upper: 10, value: small }              # below 10
//!     - { lower: 10, upper: 100, value: medium } # 10 up to (not incl.) 100
//!     - { lower: 100, value: large }             # 100 and above
//!   default: other     # optional; left out, values in no range become null
//! ```
//!
//! A range holds `lower <= x < upper`; a left-out bound is open. Ranges
//! can't overlap. Null stays null; NaN is in no range, so it gets
//! `default`. The field may be an integer, number or big_number.

mod range;
#[cfg(test)]
mod tests;

use std::sync::Arc;

use arrow_schema::{DataType, Field, SchemaRef};
use datafusion::common::{DFSchema, ScalarValue};
use datafusion::functions::math::expr_fn::isnan;
use datafusion::logical_expr::{Expr, lit, when};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::prelude::SessionContext;
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath, ValueType};

use super::append::{Appender, NewField};
use super::text_rewrite;
use crate::nodes::keys::find;
use crate::nodes::plan_cache::PlanCache;
use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};
use crate::types;
pub use range::Range;

/// Node type marker.
pub struct NumberRange;

/// Config of [`NumberRange`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct NumberRangeConfig {
    /// Number field to look at (integer, number or big_number).
    #[schemars(extend("x-smeltd-widget" = "field"))]
    pub field: String,
    /// Name of the new text field holding the range's label.
    pub target: String,
    /// Ranges, each `lower <= x < upper`; they can't overlap.
    pub ranges: Vec<Range>,
    /// Label for values in no range. Left out: such values become null.
    #[serde(default)]
    pub default: Option<String>,
}

impl NodeSpec for NumberRange {
    const TYPE: &'static str = "number_range";
    const CATEGORY: Category = Category::Transform;
    const ICON: &'static str = "ruler";
    type Config = NumberRangeConfig;
    const DESCRIPTION: &'static str = "Puts the value of a number field into a named range (lower <= x < upper) and writes the range's label to a new text field.";
    const EXAMPLE: &'static str = r"- id: size
  type: number_range
  field: amount
  target: size_class
  ranges:
    - { upper: 10, value: small }              # below 10
    - { lower: 10, upper: 100, value: medium } # 10 up to (not incl.) 100
    - { lower: 100, value: large }             # 100 and above
  default: other     # optional; left out, values in no range become null
";

    /// Checks names and ranges; the field and its type are checked per set
    /// of incoming fields.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        let root = KeyPath::root();
        if config.field.trim().is_empty() {
            return Err(Diagnostic::error("\"field\" can't be empty.").at_path(root.key("field")));
        }
        if config.target.trim().is_empty() {
            return Err(Diagnostic::error("\"target\" can't be empty.").at_path(root.key("target")));
        }
        range::check(&config.ranges, &root.clone().key("ranges"))?;
        let appender = Appender::new(vec![NewField {
            field: Field::new(&config.target, DataType::Utf8, true),
            at: root.key("target"),
        }]);
        Ok(Box::new(Runner {
            config,
            appender,
            ctx: SessionContext::new(),
        }))
    }
}

/// The range lookup planned for one set of incoming fields.
struct Plan {
    /// `CASE` over the field, giving the label.
    expr: Arc<dyn PhysicalExpr>,
}

impl Plan {
    /// Plans the lookup against `input`.
    ///
    /// # Errors
    /// A missing field, or one that isn't a number.
    fn new(
        c: &NumberRangeConfig,
        ctx: &SessionContext,
        input: &SchemaRef,
    ) -> Result<Self, Diagnostic> {
        let at = KeyPath::root().key("field");
        let index = find(input, &c.field, at.clone())?;
        let field = input.field(index);
        let ty = match types::value_type(field) {
            Some(t @ (ValueType::Integer | ValueType::Number | ValueType::BigNumber)) => t,
            other => {
                let name = other.map_or("an unknown type", types::type_name);
                return Err(Diagnostic::error(format!(
                    "\"{}\" is {name}, not a number, so it can't be put in a range.",
                    c.field
                ))
                .with_detail(format!("its type is {}", field.data_type()))
                .at_path(at));
            }
        };
        let df = DFSchema::try_from(input.clone()).map_err(failed)?;
        let expr = ctx
            .create_physical_expr(expression(c, ty, field.data_type()), &df)
            .map_err(failed)?;
        Ok(Self { expr })
    }
}

/// `CASE WHEN x IS NULL THEN NULL [WHEN isnan(x) THEN default] WHEN <range>
/// THEN label ... ELSE default END`.
///
/// Arrow orders floats totally: NaN sorts above everything. NaN is sent to
/// `default` before the ranges, so it never lands in an open-ended range.
fn expression(c: &NumberRangeConfig, ty: ValueType, data_type: &DataType) -> Expr {
    let x = text_rewrite::source(&c.field);
    let none = lit(ScalarValue::Utf8(None));
    let fallback = c.default.as_deref().map_or_else(|| none.clone(), lit);
    let mut builder = when(x.clone().is_null(), none);
    if ty == ValueType::Number {
        builder = builder.when(isnan(x.clone()), fallback.clone());
    }
    for r in &c.ranges {
        builder = builder.when(r.condition(&x, ty, data_type), lit(r.value.as_str()));
    }
    // `otherwise` only fails without a `when`, and there is always the null one.
    builder.otherwise(fallback).expect("case has a when branch")
}

/// DataFusion errors: not expected once the field is checked.
fn failed(e: impl std::fmt::Display) -> Diagnostic {
    Diagnostic::error("The ranges could not be applied.").with_detail(e.to_string())
}

/// Runnable [`NumberRange`].
struct Runner {
    /// Checked config.
    config: NumberRangeConfig,
    /// Appends the label field.
    appender: Appender,
    /// DataFusion session, for planning the lookup.
    ctx: SessionContext,
}

impl Node for Runner {
    /// Labels each batch.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        let Runner {
            config,
            mut appender,
            ctx,
        } = *self;
        Box::pin(async move {
            let mut plan = PlanCache::default();
            while let Some(batch) = io.input.recv().await {
                let plan = plan.get(batch.schema_ref(), |s| Plan::new(&config, &ctx, s))?;
                let labels = plan
                    .expr
                    .evaluate(&batch)
                    .and_then(|v| v.into_array(batch.num_rows()))
                    .map_err(failed)?;
                if !io.output.send(appender.append(&batch, [labels])?).await {
                    break;
                }
            }
            Ok(())
        })
    }
}
