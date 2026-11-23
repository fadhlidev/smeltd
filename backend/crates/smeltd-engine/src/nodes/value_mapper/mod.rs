//! `value_mapper`: maps values of one text field to other values, through a
//! fixed list of pairs.
//!
//! ```yaml
//! - id: sex
//!   type: value_mapper
//!   field: sex_code
//!   out: sex            # optional; left out, sex_code is changed in place
//!   map:
//!     - { from: M, to: male }
//!     - { from: F, to: female }
//!   default: other      # optional; left out, unmatched values stay as they are
//!   null_to: unknown    # optional; left out, nulls stay null
//! ```
//!
//! Matching is exact (case and spaces count). The mapping is a DataFusion
//! `CASE field WHEN ... THEN ...` expression, which turns literal pairs into a
//! hash lookup.

#[cfg(test)]
mod tests;

use std::collections::HashSet;

use datafusion::logical_expr::{Expr, case, lit, when};
use datafusion::prelude::SessionContext;
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use super::text_rewrite::{self, Plan, Rewrite};
use crate::nodes::plan_cache::PlanCache;
use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};

/// Node type marker.
pub struct ValueMapper;

/// Config of [`ValueMapper`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ValueMapperConfig {
    /// Incoming text field.
    #[schemars(extend("x-smeltd-widget" = "field"))]
    pub field: String,
    /// New field for the result. Left out: `field` is changed in place.
    #[serde(default)]
    pub out: Option<String>,
    /// Pairs; each `from` at most once.
    pub map: Vec<Pair>,
    /// Value for anything not in `map`. Left out: unmatched values stay.
    #[serde(default)]
    pub default: Option<String>,
    /// Value for nulls. Left out: nulls stay null.
    #[serde(default)]
    pub null_to: Option<String>,
}

/// One mapping.
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Pair {
    /// Value to look for.
    pub from: String,
    /// Value to write instead.
    pub to: String,
}

impl NodeSpec for ValueMapper {
    const TYPE: &'static str = "value_mapper";
    const CATEGORY: Category = Category::Transform;
    const ICON: &'static str = "arrow-right-left";
    type Config = ValueMapperConfig;
    const DESCRIPTION: &'static str =
        "Maps values of one text field to other values, through a fixed list of pairs.";
    const EXAMPLE: &'static str = r#"- id: sex
  type: value_mapper
  field: sex_code
  out: sex            # optional; left out, sex_code is changed in place
  map:
    - { from: M, to: male }
    - { from: F, to: female }
  default: other      # optional; left out, unmatched values stay as they are
  null_to: unknown    # optional; left out, nulls stay null
"#;

    /// Checks names and pairs; the field and its type are checked per set of
    /// incoming fields.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        let root = KeyPath::root();
        if config.field.trim().is_empty() {
            return Err(Diagnostic::error("\"field\" can't be empty.").at_path(root.key("field")));
        }
        if config.out.as_deref().is_some_and(|o| o.trim().is_empty()) {
            return Err(Diagnostic::error("\"out\" can't be empty.").at_path(root.key("out")));
        }
        if config.map.is_empty() {
            return Err(
                Diagnostic::error("Add at least one pair to \"map\".").at_path(root.key("map"))
            );
        }
        let mut seen = HashSet::new();
        for (i, p) in config.map.iter().enumerate() {
            if !seen.insert(p.from.as_str()) {
                return Err(Diagnostic::error(format!(
                    "\"{}\" is mapped twice; keep one pair for it.",
                    p.from
                ))
                .at_path(root.clone().key("map").index(i).key("from")));
            }
        }
        let rewrite = Rewrite {
            expr: expression(&config),
            field: config.field,
            out: config.out,
            at: root,
        };
        Ok(Box::new(Runner {
            rewrites: vec![rewrite],
            ctx: SessionContext::new(),
        }))
    }
}

/// The mapping as `CASE`; nulls are handled apart, since a null matches no
/// `WHEN` and would otherwise get `default`.
fn expression(c: &ValueMapperConfig) -> Expr {
    let source = text_rewrite::source(&c.field);
    let mut builder = case(source.clone());
    for p in &c.map {
        builder = builder.when(lit(p.from.as_str()), lit(p.to.as_str()));
    }
    let (mapped, unmatched_kept) = match &c.default {
        Some(d) => (builder.otherwise(lit(d.as_str())), false),
        None => (builder.otherwise(source.clone()), true),
    };
    // `otherwise` only fails without a `when`, and `map` is never empty here.
    let mapped = mapped.expect("map has pairs");
    let null_value = match (&c.null_to, unmatched_kept) {
        (Some(n), _) => lit(n.as_str()),
        // Nulls already fall through to the source, which is null.
        (None, true) => return mapped,
        (None, false) => source.clone(),
    };
    when(source.is_null(), null_value)
        .otherwise(mapped)
        .expect("case has a when branch")
}

/// Runnable [`ValueMapper`].
struct Runner {
    /// The mapping, as one rewrite.
    rewrites: Vec<Rewrite>,
    /// DataFusion session, for planning the expression.
    ctx: SessionContext,
}

impl Node for Runner {
    /// Maps each batch.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        let Runner { rewrites, ctx } = *self;
        Box::pin(async move {
            let mut plan = PlanCache::default();
            while let Some(batch) = io.input.recv().await {
                let plan = plan.get(batch.schema_ref(), |s| Plan::new(&rewrites, &ctx, s))?;
                if !io.output.send(plan.apply(&batch)?).await {
                    break;
                }
            }
            Ok(())
        })
    }
}
