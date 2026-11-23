//! `split_fields`: splits one text field into several new fields.
//!
//! ```yaml
//! - id: parts
//!   type: split_fields
//!   field: line
//!   separator: ";"
//!   into:
//!     - { name: code }
//!     - { name: qty, type: integer }
//!     - { name: day, type: date, format: { mask: "%d/%m/%Y" } }
//! ```
//!
//! Part `n` goes into the `n`th entry of `into`; extra parts are dropped.
//! Missing or empty parts become null. A part that doesn't fit its `type`
//! sends the record down the error link (code `bad_value`). The split field
//! is replaced by the new ones unless `keep: true`.

mod plan;
#[cfg(test)]
mod tests;

use std::collections::HashSet;

use datafusion::prelude::SessionContext;
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath, ValueType};

use crate::nodes::plan_cache::PlanCache;
use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};
use crate::types::Format;
use plan::Plan;

/// Node type marker.
pub struct SplitFields;

/// Config of [`SplitFields`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SplitFieldsConfig {
    /// Text field to split.
    #[schemars(extend("x-smeltd-widget" = "field"))]
    pub field: String,
    /// Text between parts.
    pub separator: String,
    /// New fields, one per part, in order.
    pub into: Vec<SplitPart>,
    /// Keep the split field next to the new ones.
    #[serde(default)]
    pub keep: bool,
}

/// One new field.
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SplitPart {
    /// Name of the new field.
    pub name: String,
    /// Type the part is read as. Defaults to `string`.
    #[serde(rename = "type", default)]
    pub ty: Option<ValueType>,
    /// How the part is written, when it isn't plain.
    #[serde(default)]
    pub format: Format,
}

impl NodeSpec for SplitFields {
    const TYPE: &'static str = "split_fields";
    const CATEGORY: Category = Category::Transform;
    const ICON: &'static str = "scissors";
    type Config = SplitFieldsConfig;
    const DESCRIPTION: &'static str = "Splits one text field into several new fields.";
    const EXAMPLE: &'static str = r#"- id: parts
  type: split_fields
  field: line
  separator: ";"
  into:
    - { name: code }
    - { name: qty, type: integer }
    - { name: day, type: date, format: { mask: "%d/%m/%Y" } }
"#;

    /// Checks names; the field and the types are checked per set of
    /// incoming fields.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        check(&config)?;
        Ok(Box::new(Runner {
            config,
            ctx: SessionContext::new(),
        }))
    }
}

/// Checks a config on its own: names present and not repeated.
///
/// # Errors
/// Empty `field`, `separator` or names, no `into`, or a name used twice.
fn check(c: &SplitFieldsConfig) -> Result<(), Diagnostic> {
    let root = KeyPath::root();
    if c.field.trim().is_empty() {
        return Err(Diagnostic::error("\"field\" can't be empty.").at_path(root.key("field")));
    }
    if c.separator.is_empty() {
        return Err(
            Diagnostic::error("\"separator\" can't be empty.").at_path(root.key("separator"))
        );
    }
    if c.into.is_empty() {
        return Err(
            Diagnostic::error("Add at least one field in \"into\".").at_path(root.key("into"))
        );
    }
    let mut seen = HashSet::new();
    for (i, p) in c.into.iter().enumerate() {
        let at = root.clone().key("into").index(i).key("name");
        if p.name.trim().is_empty() {
            return Err(Diagnostic::error("Field names can't be empty.").at_path(at));
        }
        if !seen.insert(p.name.as_str()) {
            return Err(Diagnostic::error(format!("\"{}\" is listed twice.", p.name)).at_path(at));
        }
    }
    Ok(())
}

/// Runnable [`SplitFields`].
struct Runner {
    /// Checked config.
    config: SplitFieldsConfig,
    /// DataFusion session, for planning the parts.
    ctx: SessionContext,
}

impl Node for Runner {
    /// Splits each batch; records with parts of the wrong type are rejected.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        let Runner { config, ctx } = *self;
        Box::pin(async move {
            let mut plan = PlanCache::default();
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
