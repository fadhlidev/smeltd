//! Execution of [`super::RegexEvaluation`].

use std::sync::Arc;

use arrow_array::builder::{BooleanBuilder, StringBuilder};
use arrow_array::cast::AsArray;
use arrow_array::{Array as _, ArrayRef, BooleanArray, RecordBatch};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use arrow_select::filter::filter_record_batch;
use smeltd_core::{Diagnostic, KeyPath};

use super::Checked;
use crate::nodes::file_read::arrow_problem;
use crate::nodes::keys::find as find_field;
use crate::nodes::plan_cache::PlanCache;
use crate::pipeline::{Node, NodeFuture, NodeIo, Rejection};
use crate::types;

/// Runnable `regex_evaluation` node.
pub(super) struct Evaluator {
    /// Validated configuration.
    spec: Checked,
}

impl Evaluator {
    /// Creates an evaluator for `spec`.
    pub(super) fn new(spec: Checked) -> Self {
        Self { spec }
    }
}

/// Cached per-schema source column index and output schema.
struct BatchPlan {
    /// Index of the input text column.
    src_index: usize,
    /// Output Arrow schema (incoming columns + `result_field` + `captures`).
    out_schema: SchemaRef,
}

impl Node for Evaluator {
    /// Evaluates the regex on every incoming batch and routes conversion errors.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let mut plans: PlanCache<BatchPlan> = PlanCache::default();
            while let Some(batch) = io.input.recv().await {
                let plan =
                    plans.get(batch.schema_ref(), |schema| build_plan(&self.spec, schema))?;
                let (out, rejections) = evaluate(&self.spec, &batch, plan)?;
                if !rejections.is_empty() {
                    io.output.reject(&batch, &rejections).await?;
                }
                if out.num_rows() > 0 && !io.output.send(out).await {
                    break;
                }
            }
            Ok(())
        })
    }
}

/// Validates input schema and builds the output schema once per schema shape.
fn build_plan(spec: &Checked, schema: &Schema) -> Result<BatchPlan, Diagnostic> {
    let src_index = find_field(schema, &spec.field, KeyPath::root().key("field"))?;
    let src_type = schema.field(src_index).data_type();
    if !matches!(
        src_type,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
    ) {
        return Err(Diagnostic::error(format!(
            "Field \"{}\" must be text for regex_evaluation.",
            spec.field
        ))
        .with_detail(format!("found {src_type}"))
        .at_path(KeyPath::root().key("field")));
    }

    let mut fields: Vec<Field> = schema.fields().iter().map(|f| f.as_ref().clone()).collect();
    if schema.field_with_name(&spec.result_field).is_ok() {
        return Err(Diagnostic::error(format!(
            "The records already have a field \"{}\". Pick another \"result_field\".",
            spec.result_field
        ))
        .at_path(KeyPath::root().key("result_field")));
    }
    fields.push(Field::new(&spec.result_field, DataType::Boolean, false));

    for (i, cap) in spec.captures.iter().enumerate() {
        if schema.field_with_name(&cap.name).is_ok() {
            return Err(Diagnostic::error(format!(
                "The records already have a field \"{}\". Pick another capture \"name\".",
                cap.name
            ))
            .at_path(KeyPath::root().key("captures").index(i).key("name")));
        }
        fields.push(types::field(&cap.name, cap.value_type, cap.scale));
    }

    Ok(BatchPlan {
        src_index,
        out_schema: Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone())),
    })
}

/// Evaluates `spec.regex` on `batch`, returning the kept output batch and any
/// per-row capture conversion rejections.
fn evaluate(
    spec: &Checked,
    batch: &RecordBatch,
    plan: &BatchPlan,
) -> Result<(RecordBatch, Vec<Rejection>), Diagnostic> {
    let rows = batch.num_rows();
    let col = batch.column(plan.src_index);
    let mut matches = BooleanBuilder::with_capacity(rows);
    let mut cap_builders: Vec<StringBuilder> = spec
        .captures
        .iter()
        .map(|_| StringBuilder::with_capacity(rows, rows * 8))
        .collect();

    for row in 0..rows {
        let text = text_at(col, row);
        match text {
            None => {
                matches.append_value(false);
                for b in &mut cap_builders {
                    b.append_null();
                }
            }
            Some(s) => {
                if spec.captures.is_empty() {
                    matches.append_value(spec.regex.is_match(s));
                } else if let Some(caps) = spec.regex.captures(s) {
                    matches.append_value(true);
                    for (cap_spec, b) in spec.captures.iter().zip(&mut cap_builders) {
                        match caps.get(cap_spec.group_index) {
                            Some(m) => b.append_value(m.as_str()),
                            None => b.append_null(),
                        }
                    }
                } else {
                    matches.append_value(false);
                    for b in &mut cap_builders {
                        b.append_null();
                    }
                }
            }
        }
    }

    let mut columns = batch.columns().to_vec();
    columns.push(Arc::new(matches.finish()) as ArrayRef);

    let mut bad_rows: Vec<Option<Rejection>> = vec![None; rows];
    for (cap_spec, mut builder) in spec.captures.iter().zip(cap_builders) {
        let raw: ArrayRef = Arc::new(builder.finish());
        let converted = match &cap_spec.converter {
            None => raw,
            Some(conv) => {
                let (arr, bads) = conv.convert_lenient(&raw)?;
                for b in bads {
                    let msg = b.to_diagnostic(cap_spec.mask.as_deref()).summary;
                    bad_rows[b.row].get_or_insert_with(|| {
                        Rejection::new(b.row, "bad_value", msg).on_field(&cap_spec.name)
                    });
                }
                arr
            }
        };
        columns.push(converted);
    }

    let full = RecordBatch::try_new(plan.out_schema.clone(), columns).map_err(arrow_problem)?;
    let rejections: Vec<Rejection> = bad_rows.iter().flatten().cloned().collect();
    if rejections.is_empty() {
        return Ok((full, rejections));
    }

    let keep = BooleanArray::from_iter(bad_rows.iter().map(|r| Some(r.is_none())));
    let kept = filter_record_batch(&full, &keep).map_err(arrow_problem)?;
    Ok((kept, rejections))
}

/// Reads the string value at `row` from a `Utf8`, `LargeUtf8`, or `Utf8View` column.
fn text_at(col: &ArrayRef, row: usize) -> Option<&str> {
    if col.is_null(row) {
        return None;
    }
    match col.data_type() {
        DataType::Utf8 => Some(col.as_string::<i32>().value(row)),
        DataType::LargeUtf8 => Some(col.as_string::<i64>().value(row)),
        DataType::Utf8View => Some(col.as_string_view().value(row)),
        _ => None,
    }
}
