//! `if_null`: fills nulls in some fields with a constant.
//!
//! ```yaml
//! - id: fill
//!   type: if_null
//!   fields:
//!     - { field: city, value: unknown }
//!     - { field: qty, value: 0 }
//!     - { field: born, value: "01/01/1900", format: { mask: "%d/%m/%Y" } }
//! ```
//!
//! The value is read as the field's own type, so the field keeps its type.

#[cfg(test)]
mod tests;

use arrow_arith::boolean::is_not_null;
use arrow_array::{ArrayRef, Scalar};
use arrow_schema::ArrowError;
use arrow_select::zip::zip;
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::Diagnostic;

use super::field_value::{self, FieldValue, Plan};
use crate::nodes::plan_cache::PlanCache;
use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};

/// Node type marker.
pub struct IfNull;

/// Config of [`IfNull`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct IfNullConfig {
    /// Fields to fill, each with the value for its nulls.
    pub fields: Vec<FieldValue>,
}

impl NodeSpec for IfNull {
    const TYPE: &'static str = "if_null";
    const CATEGORY: Category = Category::Utility;
    const ICON: &'static str = "shield-question";
    type Config = IfNullConfig;
    const DESCRIPTION: &'static str = "Fills nulls in some fields with a constant.";
    const EXAMPLE: &'static str = r#"- id: fill
  type: if_null
  fields:
    - { field: city, value: unknown }
    - { field: qty, value: 0 }
    - { field: born, value: "01/01/1900", format: { mask: "%d/%m/%Y" } }
"#;

    /// Checks the entries; values are typed per set of incoming fields.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        field_value::check(&config.fields)?;
        Ok(Box::new(Runner { config }))
    }
}

/// `column` with its nulls replaced by `value`.
fn fill(column: &ArrayRef, value: &Scalar<ArrayRef>) -> Result<ArrayRef, ArrowError> {
    if column.null_count() == 0 {
        return Ok(column.clone());
    }
    zip(&is_not_null(column.as_ref())?, column, value)
}

/// Runnable [`IfNull`].
struct Runner {
    /// Checked config.
    config: IfNullConfig,
}

impl Node for Runner {
    /// Fills each batch.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        let fields = self.config.fields;
        Box::pin(async move {
            let mut plan = PlanCache::default();
            while let Some(batch) = io.input.recv().await {
                let plan = plan.get(batch.schema_ref(), |s| Plan::new(&fields, s))?;
                if !io.output.send(plan.apply(&batch, fill)?).await {
                    break;
                }
            }
            Ok(())
        })
    }
}
