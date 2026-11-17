//! A [`SplitFieldsConfig`] bound to one set of incoming fields.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::{ArrayRef, BooleanArray, RecordBatch, RecordBatchOptions};
use arrow_schema::{Field, Schema, SchemaRef};
use arrow_select::filter::filter_record_batch;
use datafusion::common::DFSchema;
use datafusion::functions::expr_fn as f;
use datafusion::logical_expr::lit;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::prelude::SessionContext;
use smeltd_core::{Diagnostic, KeyPath, ValueType};
use smeltd_spec::suggest::hint;

use super::SplitFieldsConfig;
use crate::nodes::text_rewrite;
use crate::pipeline::Rejection;
use crate::types::{self, Converter};

/// One new field, ready to run.
struct Part {
    /// Field name, for rejections.
    name: String,
    /// `nullif(split_part(field, separator, n), '')`.
    expr: Arc<dyn PhysicalExpr>,
    /// Conversion to the part's `type`, if not text.
    convert: Option<Converter>,
}

/// The config bound to one set of incoming fields.
pub(super) struct Plan {
    /// Incoming fields this plan was built for.
    input: SchemaRef,
    /// Outgoing fields.
    output: SchemaRef,
    /// Index of the split field among the incoming ones.
    source: usize,
    /// Keep the split field.
    keep: bool,
    /// New fields, in order.
    parts: Vec<Part>,
}

/// DataFusion errors: not expected once the field is checked.
fn failed(e: impl std::fmt::Display) -> Diagnostic {
    Diagnostic::error("The field could not be split.").with_detail(e.to_string())
}

impl Plan {
    /// Plans every part against `input`.
    ///
    /// # Errors
    /// Missing or non-text field, a format that doesn't fit a `type`, or a
    /// new name the records already use.
    pub fn new(
        c: &SplitFieldsConfig,
        ctx: &SessionContext,
        input: &SchemaRef,
    ) -> Result<Self, Diagnostic> {
        let root = KeyPath::root();
        let Ok(source) = input.index_of(&c.field) else {
            let names = input.fields().iter().map(|f| f.name().as_str());
            return Err(Diagnostic::error(format!(
                "There is no field \"{}\" here.{}",
                c.field,
                hint(&c.field, names)
            ))
            .at_path(root.key("field")));
        };
        let field = input.field(source);
        if types::value_type(field) != Some(ValueType::String) {
            return Err(Diagnostic::error(format!(
                "\"{}\" is not text, so it can't be split.",
                c.field
            ))
            .with_detail("turn it into text first with select_values")
            .at_path(root.key("field")));
        }
        let df = DFSchema::try_from(input.clone()).map_err(failed)?;
        let mut parts = Vec::with_capacity(c.into.len());
        let mut new = Vec::with_capacity(c.into.len());
        for (i, p) in c.into.iter().enumerate() {
            let at = |key: &str| root.clone().key("into").index(i).key(key);
            let clash = input.index_of(&p.name).is_ok_and(|j| c.keep || j != source);
            if clash {
                return Err(Diagnostic::error(format!(
                    "The records already have a field \"{}\".",
                    p.name
                ))
                .with_detail("pick another name, or drop the field first with select_values")
                .at_path(at("name")));
            }
            let n = i64::try_from(i + 1).map_err(failed)?;
            let part = f::split_part(
                text_rewrite::source(&c.field),
                lit(c.separator.as_str()),
                lit(n),
            );
            let expr = ctx
                .create_physical_expr(f::nullif(part, lit("")), &df)
                .map_err(failed)?;
            let text = expr.data_type(input).map_err(failed)?;
            let ty = p.ty.unwrap_or(ValueType::String);
            let convert = if ty == ValueType::String && p.format == Default::default() {
                None
            } else {
                let at = root.clone().key("into").index(i);
                Some(Converter::new(&text, ty, None, &p.format).map_err(|d| d.under(&at))?)
            };
            let out = convert.as_ref().map_or(text, |c| c.target().clone());
            new.push(Field::new(&p.name, out, true));
            parts.push(Part {
                name: p.name.clone(),
                expr,
                convert,
            });
        }
        let mut fields: Vec<Field> = Vec::with_capacity(input.fields().len() + new.len());
        for (j, f) in input.fields().iter().enumerate() {
            if j == source {
                if c.keep {
                    fields.push(f.as_ref().clone());
                }
                fields.append(&mut new);
            } else {
                fields.push(f.as_ref().clone());
            }
        }
        Ok(Self {
            input: input.clone(),
            output: Arc::new(Schema::new_with_metadata(fields, input.metadata().clone())),
            source,
            keep: c.keep,
            parts,
        })
    }

    /// True when this plan was built for these incoming fields.
    pub fn fits(&self, input: &SchemaRef) -> bool {
        Arc::ptr_eq(&self.input, input) || *self.input == **input
    }

    /// `batch` with the field split, minus records with a part not fitting
    /// its `type`, plus one rejection per such record.
    ///
    /// # Errors
    /// DataFusion failing to evaluate a part (not expected).
    pub fn apply(&self, batch: &RecordBatch) -> Result<(RecordBatch, Vec<Rejection>), Diagnostic> {
        let rows = batch.num_rows();
        let mut new: Vec<ArrayRef> = Vec::with_capacity(self.parts.len());
        let mut bad: BTreeMap<usize, Rejection> = BTreeMap::new();
        for p in &self.parts {
            let text = p
                .expr
                .evaluate(batch)
                .and_then(|v| v.into_array(rows))
                .map_err(failed)?;
            let Some(c) = &p.convert else {
                new.push(text);
                continue;
            };
            let (converted, bad_values) = c
                .convert_lenient(&text)
                .map_err(|d| d.with_detail(format!("field `{}`", p.name)))?;
            for b in bad_values {
                bad.entry(b.row).or_insert_with(|| {
                    let message = b.to_diagnostic(None).summary;
                    Rejection::new(b.row, "bad_value", message).on_field(&p.name)
                });
            }
            new.push(converted);
        }
        let mut columns = Vec::with_capacity(self.output.fields().len());
        for (j, column) in batch.columns().iter().enumerate() {
            if j == self.source {
                if self.keep {
                    columns.push(column.clone());
                }
                columns.append(&mut new);
            } else {
                columns.push(column.clone());
            }
        }
        let options = RecordBatchOptions::new().with_row_count(Some(rows));
        let out = RecordBatch::try_new_with_options(self.output.clone(), columns, &options)
            .map_err(failed)?;
        if bad.is_empty() {
            return Ok((out, Vec::new()));
        }
        let keep: BooleanArray = (0..rows).map(|r| Some(!bad.contains_key(&r))).collect();
        let out = filter_record_batch(&out, &keep).map_err(failed)?;
        Ok((out, bad.into_values().collect()))
    }
}
