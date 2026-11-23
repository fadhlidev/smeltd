//! `string_operations`: trims, changes case, keeps or drops digits and pads
//! text fields, in place or into new fields.
//!
//! ```yaml
//! - id: tidy
//!   type: string_operations
//!   fields:
//!     - { field: name, trim: both, case: title }
//!     - { field: phone, out: phone_digits, digits: only }
//!     - { field: code, pad: { length: 6, with: "0", side: left } }
//! ```
//!
//! Operations run in a fixed order: `trim`, `digits`, `case`, `pad`. Padding
//! never cuts longer values. Each operation is a DataFusion string function
//! (`btrim`, `regexp_replace`, `initcap`, `lpad`, ...), evaluated column-wise.
//! Fields left alone are passed on without copying.

#[cfg(test)]
mod tests;

use datafusion::functions::expr_fn as f;
use datafusion::logical_expr::{Expr, lit, when};
use datafusion::prelude::SessionContext;
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use super::text_rewrite::{self, Plan, Rewrite};
use crate::nodes::plan_cache::PlanCache;
use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};

/// Node type marker.
pub struct StringOperations;

/// Config of [`StringOperations`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct StringOperationsConfig {
    /// Fields to change, each with its operations.
    pub fields: Vec<FieldOps>,
}

/// Operations on one text field.
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct FieldOps {
    /// Incoming text field.
    #[schemars(extend("x-smeltd-widget" = "field"))]
    pub field: String,
    /// New field for the result. Left out: `field` is changed in place.
    #[serde(default)]
    pub out: Option<String>,
    /// Removes spaces at the start, the end, or both.
    #[serde(default)]
    pub trim: Option<Trim>,
    /// Keeps only the digits, or removes them.
    #[serde(default)]
    pub digits: Option<Digits>,
    /// Upper, lower or title case.
    #[serde(default)]
    pub case: Option<Case>,
    /// Fills short values up to a length.
    #[serde(default)]
    pub pad: Option<Pad>,
}

/// Which sides to trim.
#[derive(Debug, Clone, Copy, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum Trim {
    /// Start only.
    Left,
    /// End only.
    Right,
    /// Start and end.
    Both,
}

/// What to do with digits.
#[derive(Debug, Clone, Copy, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum Digits {
    /// Keep digits, drop everything else.
    Only,
    /// Drop digits.
    Remove,
}

/// Letter case.
#[derive(Debug, Clone, Copy, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum Case {
    /// `HELLO WORLD`.
    Upper,
    /// `hello world`.
    Lower,
    /// `Hello World`: first letter of each word upper, the rest lower.
    Title,
}

/// Padding of short values.
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Pad {
    /// Length (in characters) to fill up to. Longer values are left as they are.
    pub length: u32,
    /// Fill characters. Defaults to a space.
    #[serde(default = "space")]
    pub with: String,
    /// Where to add them. Defaults to `left`.
    #[serde(default)]
    pub side: Side,
}

/// Side padding goes on.
#[derive(Debug, Clone, Copy, Default, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum Side {
    /// Before the value (`007`).
    #[default]
    Left,
    /// After the value (`ab  `).
    Right,
}

/// Default fill: one space.
fn space() -> String {
    " ".into()
}

impl NodeSpec for StringOperations {
    const TYPE: &'static str = "string_operations";
    const CATEGORY: Category = Category::Transform;
    const ICON: &'static str = "type";
    type Config = StringOperationsConfig;
    const DESCRIPTION: &'static str = "Trims, changes case, keeps or drops digits and pads text fields, in place or into new fields.";
    const EXAMPLE: &'static str = r#"- id: tidy
  type: string_operations
  fields:
    - { field: name, trim: both, case: title }
    - { field: phone, out: phone_digits, digits: only }
    - { field: code, pad: { length: 6, with: "0", side: left } }
"#;

    /// Checks the config; fields and their types are checked per set of
    /// incoming fields.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        check(&config)?;
        Ok(Box::new(Runner {
            rewrites: rewrites(&config),
            ctx: SessionContext::new(),
            plan: PlanCache::default(),
        }))
    }
}

/// Checks a config on its own: names, at least one operation, padding.
fn check(c: &StringOperationsConfig) -> Result<(), Diagnostic> {
    let root = KeyPath::root().key("fields");
    if c.fields.is_empty() {
        return Err(Diagnostic::error("Add at least one field to change.").at_path(root));
    }
    text_rewrite::check_targets(
        c.fields
            .iter()
            .map(|f| (f.field.as_str(), f.out.as_deref())),
        &root,
    )?;
    for (i, f) in c.fields.iter().enumerate() {
        let at = root.clone().index(i);
        if f.trim.is_none() && f.digits.is_none() && f.case.is_none() && f.pad.is_none() {
            return Err(Diagnostic::error(
                "Pick at least one operation: trim, digits, case or pad.",
            )
            .at_path(at));
        }
        if let Some(p) = &f.pad {
            if p.length == 0 {
                return Err(Diagnostic::error("\"length\" must be at least 1.")
                    .at_path(at.key("pad").key("length")));
            }
            if p.with.is_empty() {
                return Err(Diagnostic::error("\"with\" needs at least one character.")
                    .at_path(at.key("pad").key("with")));
            }
        }
    }
    Ok(())
}

/// The config as rewrites, one per entry.
fn rewrites(c: &StringOperationsConfig) -> Vec<Rewrite> {
    let root = KeyPath::root().key("fields");
    c.fields
        .iter()
        .enumerate()
        .map(|(i, ops)| Rewrite {
            field: ops.field.clone(),
            out: ops.out.clone(),
            expr: expression(ops),
            at: root.clone().index(i),
        })
        .collect()
}

/// The operations of `ops` as one expression, in order trim, digits, case, pad.
fn expression(ops: &FieldOps) -> Expr {
    let mut e = text_rewrite::source(&ops.field);
    if let Some(t) = ops.trim {
        e = match t {
            Trim::Left => f::ltrim(vec![e]),
            Trim::Right => f::rtrim(vec![e]),
            Trim::Both => f::btrim(vec![e]),
        };
    }
    if let Some(d) = ops.digits {
        let pattern = match d {
            Digits::Only => "[^0-9]",
            Digits::Remove => "[0-9]",
        };
        e = f::regexp_replace(e, lit(pattern), lit(""), Some(lit("g")));
    }
    if let Some(c) = ops.case {
        e = match c {
            Case::Upper => f::upper(e),
            Case::Lower => f::lower(e),
            Case::Title => f::initcap(e),
        };
    }
    if let Some(p) = &ops.pad {
        e = pad(e, p);
    }
    e
}

/// Pads `e` up to `p.length`; `lpad`/`rpad` alone would cut longer values.
fn pad(e: Expr, p: &Pad) -> Expr {
    let length = lit(i64::from(p.length));
    let args = vec![e.clone(), length.clone(), lit(p.with.as_str())];
    let padded = match p.side {
        Side::Left => f::lpad(args),
        Side::Right => f::rpad(args),
    };
    // Built from known-good parts; `otherwise` only fails on a missing `when`.
    when(f::character_length(e.clone()).gt_eq(length), e)
        .otherwise(padded)
        .expect("case has a when branch")
}

/// Runnable [`StringOperations`].
struct Runner {
    /// The checked config, as rewrites.
    rewrites: Vec<Rewrite>,
    /// DataFusion session, for planning the string functions.
    ctx: SessionContext,
    /// Plan for the last incoming fields. Rebuilt only when they change.
    plan: PlanCache<Plan>,
}

impl Node for Runner {
    /// Applies the operations to each batch.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        let Runner {
            rewrites,
            ctx,
            mut plan,
        } = *self;
        Box::pin(async move {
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
