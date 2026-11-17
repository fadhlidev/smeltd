//! A [`FormulaConfig`] bound to one set of incoming fields: each expression
//! planned by DataFusion against the fields visible to it, plus converters.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::{ArrayRef, BooleanArray, RecordBatch, RecordBatchOptions};
use arrow_schema::{Field, Schema, SchemaRef};
use arrow_select::filter::filter_record_batch;
use datafusion::common::DFSchema;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::prelude::SessionContext;
use smeltd_core::{Diagnostic, KeyPath};

use super::FormulaConfig;
use crate::nodes::append::{Appender, NewField};
use crate::pipeline::Rejection;
use crate::types::{Converter, Format};

/// One computed field, ready to run.
struct Step {
    /// Field name, for messages.
    name: String,
    /// Incoming plus earlier computed fields: what the expression sees.
    sees: SchemaRef,
    /// Planned expression.
    expr: Arc<dyn PhysicalExpr>,
    /// Conversion to the configured `type`, if any.
    convert: Option<Converter>,
    /// Sent on (not `remove`).
    keep: bool,
}

/// The config bound to one set of incoming fields.
pub struct Plan {
    /// Incoming fields this plan was built for.
    input: SchemaRef,
    /// Steps, in config order.
    steps: Vec<Step>,
    /// Appends the kept fields.
    appender: Appender,
}

impl Plan {
    /// Plans every expression against `input` and the fields before it.
    ///
    /// # Errors
    /// Unknown fields or functions, mismatched types, an impossible `type`,
    /// or a name the records already use.
    pub fn new(
        config: &FormulaConfig,
        ctx: &SessionContext,
        input: &SchemaRef,
    ) -> Result<Self, Diagnostic> {
        let root = KeyPath::root().key("fields");
        let mut fields: Vec<Field> = input.fields().iter().map(|f| f.as_ref().clone()).collect();
        let mut steps = Vec::with_capacity(config.fields.len());
        let mut new = Vec::new();
        for (i, f) in config.fields.iter().enumerate() {
            let at = |key: &str| root.clone().index(i).key(key);
            if input.field_with_name(&f.name).is_ok() {
                return Err(Diagnostic::error(format!(
                    "The records already have a field \"{}\".",
                    f.name
                ))
                .with_detail("pick another name, or drop the field first with select_values")
                .at_path(at("name")));
            }
            let sees = Arc::new(Schema::new(fields.clone()));
            let unusable = |e: datafusion::error::DataFusionError| {
                Diagnostic::error(format!(
                    "The expression of \"{}\" can't be used here.",
                    f.name
                ))
                .with_detail(e.to_string())
                .at_path(at("expression"))
            };
            let df = DFSchema::try_from(sees.clone()).map_err(unusable)?;
            let logical = ctx.parse_sql_expr(&f.expression, &df).map_err(unusable)?;
            let expr = ctx.create_physical_expr(logical, &df).map_err(unusable)?;
            let mut out = expr.data_type(&sees).map_err(unusable)?;
            let convert = match f.ty {
                Some(ty) => {
                    let c = Converter::new(&out, ty, f.scale, &Format::default())
                        .map_err(|d| d.at_path(at("type")))?;
                    out = c.target().clone();
                    Some(c)
                }
                None => None,
            };
            let field = Field::new(&f.name, out, true);
            if !f.remove {
                new.push(NewField {
                    field: field.clone(),
                    at: at("name"),
                });
            }
            fields.push(field);
            steps.push(Step {
                name: f.name.clone(),
                sees,
                expr,
                convert,
                keep: !f.remove,
            });
        }
        Ok(Self {
            input: input.clone(),
            steps,
            appender: Appender::new(new),
        })
    }

    /// True when this plan was built for these incoming fields.
    pub fn fits(&self, input: &SchemaRef) -> bool {
        Arc::ptr_eq(&self.input, input) || *self.input == **input
    }

    /// `batch` with the kept fields appended, minus records whose result
    /// didn't fit its `type`, plus one rejection per such record.
    ///
    /// # Errors
    /// DataFusion failing to evaluate an expression (e.g. integer division
    /// by 0), naming the field.
    pub fn apply(
        &mut self,
        batch: &RecordBatch,
    ) -> Result<(RecordBatch, Vec<Rejection>), Diagnostic> {
        let rows = batch.num_rows();
        let options = RecordBatchOptions::new().with_row_count(Some(rows));
        let mut columns = batch.columns().to_vec();
        let mut bad: BTreeMap<usize, Rejection> = BTreeMap::new();
        for s in &self.steps {
            let failed = |detail: String| {
                Diagnostic::error(format!("\"{}\" could not be calculated.", s.name))
                    .with_detail(detail)
            };
            let sees = RecordBatch::try_new_with_options(s.sees.clone(), columns.clone(), &options)
                .map_err(|e| failed(e.to_string()))?;
            let mut out: ArrayRef = s
                .expr
                .evaluate(&sees)
                .and_then(|v| v.into_array(rows))
                .map_err(|e| failed(e.to_string()))?;
            if let Some(c) = &s.convert {
                let (converted, bad_values) = c
                    .convert_lenient(&out)
                    .map_err(|d| d.with_detail(format!("field `{}`", s.name)))?;
                for b in bad_values {
                    bad.entry(b.row).or_insert_with(|| {
                        let message = b.to_diagnostic(None).summary;
                        Rejection::new(b.row, "bad_value", message).on_field(&s.name)
                    });
                }
                out = converted;
            }
            columns.push(out);
        }
        let kept = self
            .steps
            .iter()
            .zip(columns.drain(batch.num_columns()..))
            .filter(|(s, _)| s.keep)
            .map(|(_, c)| c);
        let out = self.appender.append(batch, kept)?;
        if bad.is_empty() {
            return Ok((out, Vec::new()));
        }
        let keep: BooleanArray = (0..rows).map(|r| Some(!bad.contains_key(&r))).collect();
        let out = filter_record_batch(&out, &keep).map_err(|e| {
            Diagnostic::error("Records with bad results could not be removed.")
                .with_detail(e.to_string())
        })?;
        Ok((out, bad.into_values().collect()))
    }
}
