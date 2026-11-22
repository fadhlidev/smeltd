//! `from_result`: sends the records the previous workflow task handed on
//! (see `to_result`), as a source at the start of a pipeline.
//!
//! ```yaml
//! - id: previous
//!   type: from_result
//!   fields:                 # optional: pick and check these, in order
//!     - { name: id, type: integer }
//!     - { name: email }
//! ```
//!
//! Without `fields` the records go out as they were kept; every batch must
//! then carry the same fields. With `fields` only those go out, in that
//! order, and a missing field or a different type fails the node. Outside a
//! workflow, or after a task that kept nothing, the node sends nothing.

use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::{Schema, SchemaRef};
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath, ValueType};

use crate::nodes::keys::find;
use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};
use crate::types::{type_name, value_type};

/// Node type marker.
pub struct FromResult;

/// Config of [`FromResult`].
#[derive(Debug, Default, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct FromResultConfig {
    /// Fields to send, in order. Empty sends every field as kept.
    #[serde(default)]
    pub fields: Vec<ResultField>,
}

/// One expected field of the previous result.
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ResultField {
    /// Field name.
    pub name: String,
    /// Expected type; any type when left out.
    #[serde(rename = "type", default)]
    pub ty: Option<ValueType>,
}

impl NodeSpec for FromResult {
    const TYPE: &'static str = "from_result";
    const CATEGORY: Category = Category::Workflow;
    const ICON: &'static str = "package-open";
    type Config = FromResultConfig;
    const DESCRIPTION: &'static str = "Sends the records the previous workflow task handed on (see `to_result`), as a source at the start of a pipeline.";
    const EXAMPLE: &'static str = r#"- id: previous
  type: from_result
  fields:                 # optional: pick and check these, in order
    - { name: id, type: integer }
    - { name: email }
"#;

    /// Checks that no field is listed twice.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        for (i, f) in config.fields.iter().enumerate() {
            if config.fields[..i].iter().any(|g| g.name == f.name) {
                return Err(
                    Diagnostic::error(format!("Field \"{}\" is listed twice.", f.name))
                        .at_path(KeyPath::root().key("fields").index(i).key("name")),
                );
            }
        }
        Ok(Box::new(Sender {
            fields: config.fields,
        }))
    }
}

/// Runnable [`FromResult`].
struct Sender {
    /// Configured fields (empty: all).
    fields: Vec<ResultField>,
}

/// How batches of one set of fields are sent: the source schema it was
/// built for, the output schema, and which source column feeds each output.
struct Plan {
    /// Schema of the batches this plan applies to.
    source: SchemaRef,
    /// Schema sent on.
    out: SchemaRef,
    /// Source column of each output field.
    columns: Vec<usize>,
}

impl Sender {
    /// Builds the plan for batches shaped like `schema`.
    ///
    /// # Errors
    /// A configured field missing from the records (at `fields[i].name`) or
    /// of another type (at `fields[i].type`).
    fn plan(&self, schema: &SchemaRef) -> Result<Plan, Diagnostic> {
        let mut columns = Vec::with_capacity(self.fields.len());
        for (i, f) in self.fields.iter().enumerate() {
            let at = KeyPath::root().key("fields").index(i);
            let c = find(schema, &f.name, at.clone().key("name"))
                .map_err(|d| d.with_detail("field missing from the previous result"))?;
            let actual = value_type(schema.field(c));
            if let Some(want) = f.ty
                && actual != Some(want)
            {
                let got = actual.map_or_else(
                    || schema.field(c).data_type().to_string(),
                    |t| type_name(t).to_owned(),
                );
                return Err(Diagnostic::error(format!(
                    "Field \"{}\" of the previous result is {got}, not {}.",
                    f.name,
                    type_name(want)
                ))
                .at_path(at.key("type")));
            }
            columns.push(c);
        }
        let out = Arc::new(Schema::new(
            columns
                .iter()
                .map(|&c| schema.field(c).clone())
                .collect::<Vec<_>>(),
        ));
        Ok(Plan {
            source: Arc::clone(schema),
            out,
            columns,
        })
    }

    /// The batch to send for `b`: as is without fields, else its configured
    /// columns (shared, not copied). Rebuilds `plan` when the fields change.
    ///
    /// # Errors
    /// See [`Sender::plan`]; without fields, a batch whose fields differ
    /// from the first one's.
    fn shape(&self, plan: &mut Option<Plan>, b: &RecordBatch) -> Result<RecordBatch, Diagnostic> {
        let schema = b.schema_ref();
        if self.fields.is_empty() {
            match plan {
                Some(p) if !same_fields(&p.source, schema) => {
                    return Err(Diagnostic::error(
                        "The previous result holds records with different fields; \
                         list the ones to read under `fields`.",
                    )
                    .with_detail(format!(
                        "first: {}; now: {}",
                        describe(&p.source),
                        describe(schema)
                    )));
                }
                Some(_) => {}
                None => {
                    *plan = Some(Plan {
                        source: Arc::clone(schema),
                        out: Arc::clone(schema),
                        columns: Vec::new(),
                    });
                }
            }
            return Ok(b.clone());
        }
        let p = match plan {
            Some(p) if Arc::ptr_eq(&p.source, schema) || *p.source == **schema => p,
            _ => plan.insert(self.plan(schema)?),
        };
        let cols = p.columns.iter().map(|&c| Arc::clone(b.column(c))).collect();
        RecordBatch::try_new(Arc::clone(&p.out), cols).map_err(|e| {
            Diagnostic::error("The previous result could not be read.").with_detail(e.to_string())
        })
    }
}

impl Node for Sender {
    /// Sends every kept batch, shaped by the plan, until done or nobody
    /// listens.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let result = Arc::clone(&io.result);
            let mut plan = None;
            for b in result.previous_records() {
                let out = self.shape(&mut plan, b)?;
                if !io.output.send(out).await {
                    break;
                }
            }
            Ok(())
        })
    }
}

/// Same names and types, in order. Nullability and metadata may differ.
fn same_fields(a: &Schema, b: &Schema) -> bool {
    a.fields().len() == b.fields().len()
        && a.fields()
            .iter()
            .zip(b.fields())
            .all(|(x, y)| x.name() == y.name() && x.data_type() == y.data_type())
}

/// `name type, ...` for messages.
fn describe(s: &Schema) -> String {
    s.fields()
        .iter()
        .map(|f| format!("{} {}", f.name(), f.data_type()))
        .collect::<Vec<_>>()
        .join(", ")
}

#[cfg(test)]
mod tests;
