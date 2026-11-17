//! `string_operations`: trims, changes case, keeps or drops digits and pads
//! text fields, in place or into new fields.
//!
//! ```yaml
//! - id: tidy
//!   type: string_operations
//!   config:
//!     fields:
//!       - { field: name, trim: both, case: title }
//!       - { field: phone, out: phone_digits, digits: only }
//!       - { field: code, pad: { length: 6, with: "0", side: left } }
//! ```
//!
//! Operations run in a fixed order: `trim`, `digits`, `case`, `pad`. Padding
//! never cuts longer values. Each operation is a DataFusion string function
//! (`btrim`, `regexp_replace`, `initcap`, `lpad`, ...), evaluated column-wise.
//! Fields left alone are passed on without copying.

mod plan;
#[cfg(test)]
mod tests;

use std::collections::HashSet;

use datafusion::prelude::SessionContext;
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::NodeSpec;
use plan::Plan;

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

impl FieldOps {
    /// Name of the field the result goes to.
    fn target(&self) -> &str {
        self.out.as_deref().unwrap_or(&self.field)
    }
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
    type Config = StringOperationsConfig;

    /// Checks the config; fields and their types are checked per set of
    /// incoming fields.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        check(&config)?;
        Ok(Box::new(Runner {
            config,
            ctx: SessionContext::new(),
            plan: None,
        }))
    }
}

/// Checks a config on its own: names, at least one operation, padding.
fn check(c: &StringOperationsConfig) -> Result<(), Diagnostic> {
    let root = KeyPath::root().key("fields");
    if c.fields.is_empty() {
        return Err(Diagnostic::error("Add at least one field to change.").at_path(root));
    }
    let mut targets = HashSet::new();
    for (i, f) in c.fields.iter().enumerate() {
        let at = root.clone().index(i);
        if f.field.trim().is_empty() {
            return Err(Diagnostic::error("\"field\" can't be empty.").at_path(at.key("field")));
        }
        let target_key = if f.out.is_some() { "out" } else { "field" };
        if f.target().trim().is_empty() {
            return Err(Diagnostic::error("\"out\" can't be empty.").at_path(at.key("out")));
        }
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
        if !targets.insert(f.target()) {
            return Err(Diagnostic::error(format!(
                "\"{}\" is written twice. Put all its operations in one entry.",
                f.target()
            ))
            .at_path(at.key(target_key)));
        }
    }
    Ok(())
}

/// Runnable [`StringOperations`].
struct Runner {
    /// Checked config.
    config: StringOperationsConfig,
    /// DataFusion session, for planning the string functions.
    ctx: SessionContext,
    /// Plan for the last incoming fields. Rebuilt only when they change.
    plan: Option<Plan>,
}

impl Node for Runner {
    /// Applies the operations to each batch.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        let Runner {
            config,
            ctx,
            mut plan,
        } = *self;
        Box::pin(async move {
            while let Some(batch) = io.input.recv().await {
                if !plan.as_ref().is_some_and(|p| p.fits(batch.schema_ref())) {
                    plan = Some(Plan::new(&config, &ctx, batch.schema_ref())?);
                }
                let plan = plan.as_ref().expect("planned just above");
                if !io.output.send(plan.apply(&batch)?).await {
                    break;
                }
            }
            Ok(())
        })
    }
}
