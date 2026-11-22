//! `null_if`: turns a field's value into null when it equals a constant.
//!
//! ```yaml
//! - id: blanks
//!   type: null_if
//!   fields:
//!     - { field: city, value: "N/A" }
//!     - { field: qty, value: -1 }
//!     - { field: born, value: "01/01/1900", format: { mask: "%d/%m/%Y" } }
//! ```
//!
//! The value is read as the field's own type, so `qty: -1` compares numbers
//! and the field keeps its type.

#[cfg(test)]
mod tests;

use arrow_array::{ArrayRef, Scalar};
use arrow_ord::cmp::eq;
use arrow_schema::ArrowError;
use arrow_select::nullif::nullif;
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::Diagnostic;

use super::field_value::{self, FieldValue, Plan};
use crate::nodes::plan_cache::PlanCache;
use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};

/// Node type marker.
pub struct NullIf;

/// Config of [`NullIf`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct NullIfConfig {
    /// Fields to check, each with the value that becomes null.
    pub fields: Vec<FieldValue>,
}

impl NodeSpec for NullIf {
    const TYPE: &'static str = "null_if";
    const CATEGORY: Category = Category::Utility;
    const ICON: &'static str = "eraser";
    type Config = NullIfConfig;
    const DESCRIPTION: &'static str = "Turns a field's value into null when it equals a constant.";
    const EXAMPLE: &'static str = r#"- id: blanks
  type: null_if
  fields:
    - { field: city, value: "N/A" }
    - { field: qty, value: -1 }
    - { field: born, value: "01/01/1900", format: { mask: "%d/%m/%Y" } }
"#;

    /// Checks the entries; values are typed per set of incoming fields.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        field_value::check(&config.fields)?;
        Ok(Box::new(Runner { config }))
    }
}

/// `column` with values equal to `value` set to null.
fn blank(column: &ArrayRef, value: &Scalar<ArrayRef>) -> Result<ArrayRef, ArrowError> {
    let matches = eq(column, value)?;
    if matches.true_count() == 0 {
        return Ok(column.clone());
    }
    nullif(column.as_ref(), &matches)
}

/// Runnable [`NullIf`].
struct Runner {
    /// Checked config.
    config: NullIfConfig,
}

impl Node for Runner {
    /// Blanks matching values in each batch.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        let fields = self.config.fields;
        Box::pin(async move {
            let mut plan = PlanCache::default();
            while let Some(batch) = io.input.recv().await {
                let plan = plan.get(batch.schema_ref(), |s| Plan::new(&fields, s))?;
                if !io.output.send(plan.apply(&batch, blank)?).await {
                    break;
                }
            }
            Ok(())
        })
    }
}
