//! `concat_fields`: joins several fields into one new text field.
//!
//! ```yaml
//! - id: name
//!   type: concat_fields
//!   config:
//!     target: full_name
//!     fields: [first_name, middle_name, last_name]
//!     separator: " "
//! ```
//!
//! Values that aren't text are written the way they are shown elsewhere
//! (`42`, `2024-01-31`). Null values are skipped together with their
//! separator; a record where every field is null gets an empty text. The join
//! is DataFusion's `concat_ws`.

#[cfg(test)]
mod tests;

use std::sync::Arc;

use arrow_schema::{DataType, Field, SchemaRef};
use datafusion::common::DFSchema;
use datafusion::functions::expr_fn::concat_ws;
use datafusion::logical_expr::{cast, lit};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::prelude::SessionContext;
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath, ValueType};
use smeltd_spec::suggest::hint;

use super::append::{Appender, NewField};
use super::text_rewrite;
use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::NodeSpec;
use crate::types;

/// Node type marker.
pub struct ConcatFields;

/// Config of [`ConcatFields`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ConcatFieldsConfig {
    /// Name of the new text field.
    pub target: String,
    /// Fields to join, in order. A field may appear more than once.
    pub fields: Vec<String>,
    /// Text put between values. Defaults to nothing.
    #[serde(default)]
    pub separator: String,
}

impl NodeSpec for ConcatFields {
    const TYPE: &'static str = "concat_fields";
    type Config = ConcatFieldsConfig;

    /// Checks names; fields and their types are checked per set of incoming
    /// fields.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        let root = KeyPath::root();
        if config.target.trim().is_empty() {
            return Err(Diagnostic::error("\"target\" can't be empty.").at_path(root.key("target")));
        }
        if config.fields.is_empty() {
            return Err(
                Diagnostic::error("Add at least one field to join.").at_path(root.key("fields"))
            );
        }
        if let Some(i) = config.fields.iter().position(|f| f.trim().is_empty()) {
            return Err(Diagnostic::error("Field names can't be empty.")
                .at_path(root.key("fields").index(i)));
        }
        let appender = Appender::new(vec![NewField {
            field: Field::new(&config.target, DataType::Utf8, true),
            at: KeyPath::root().key("target"),
        }]);
        Ok(Box::new(Runner {
            config,
            appender,
            ctx: SessionContext::new(),
        }))
    }
}

/// The join planned for one set of incoming fields.
struct Plan {
    /// Incoming fields it was built for.
    input: SchemaRef,
    /// `concat_ws` over the fields, cast to text.
    expr: Arc<dyn PhysicalExpr>,
}

impl Plan {
    /// Plans the join against `input`.
    ///
    /// # Errors
    /// A missing field, or one that can't be written as text (binary, lists).
    fn new(
        c: &ConcatFieldsConfig,
        ctx: &SessionContext,
        input: &SchemaRef,
    ) -> Result<Self, Diagnostic> {
        let mut args = Vec::with_capacity(c.fields.len());
        for (i, name) in c.fields.iter().enumerate() {
            let at = KeyPath::root().key("fields").index(i);
            let Ok(index) = input.index_of(name) else {
                let names = input.fields().iter().map(|f| f.name().as_str());
                return Err(Diagnostic::error(format!(
                    "There is no field \"{name}\" here.{}",
                    hint(name, names)
                ))
                .at_path(at));
            };
            let field = input.field(index);
            if !matches!(types::value_type(field), Some(t) if t != ValueType::Binary) {
                return Err(Diagnostic::error(format!(
                    "\"{name}\" can't be written as text, so it can't be joined."
                ))
                .with_detail(format!("its type is {}", field.data_type()))
                .at_path(at));
            }
            args.push(cast(text_rewrite::source(name), DataType::Utf8));
        }
        let df = DFSchema::try_from(input.clone()).map_err(failed)?;
        let expr = ctx
            .create_physical_expr(concat_ws(lit(c.separator.as_str()), args), &df)
            .map_err(failed)?;
        Ok(Self {
            input: input.clone(),
            expr,
        })
    }

    /// True when built for these incoming fields.
    fn fits(&self, input: &SchemaRef) -> bool {
        Arc::ptr_eq(&self.input, input) || *self.input == **input
    }
}

/// DataFusion errors: not expected once the fields are checked.
fn failed(e: impl std::fmt::Display) -> Diagnostic {
    Diagnostic::error("The fields could not be joined.").with_detail(e.to_string())
}

/// Runnable [`ConcatFields`].
struct Runner {
    /// Checked config.
    config: ConcatFieldsConfig,
    /// Appends the target field.
    appender: Appender,
    /// DataFusion session, for planning the join.
    ctx: SessionContext,
}

impl Node for Runner {
    /// Joins the fields of each batch into the target field.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        let Runner {
            config,
            mut appender,
            ctx,
        } = *self;
        Box::pin(async move {
            let mut plan: Option<Plan> = None;
            while let Some(batch) = io.input.recv().await {
                if !plan.as_ref().is_some_and(|p| p.fits(batch.schema_ref())) {
                    plan = Some(Plan::new(&config, &ctx, batch.schema_ref())?);
                }
                let plan = plan.as_ref().expect("planned just above");
                let joined = plan
                    .expr
                    .evaluate(&batch)
                    .and_then(|v| v.into_array(batch.num_rows()))
                    .map_err(failed)?;
                if !io.output.send(appender.append(&batch, [joined])?).await {
                    break;
                }
            }
            Ok(())
        })
    }
}
