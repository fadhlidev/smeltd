//! Vectorized execution of [`super::CloneRecord`].

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{Array as _, ArrayRef, BooleanArray, Int64Array, RecordBatch, UInt32Array};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use arrow_select::take::take;
use smeltd_core::{Diagnostic, KeyPath};

use super::{Checked, CloneCount};
use crate::nodes::file_read::arrow_problem;
use crate::nodes::keys::find as find_field;
use crate::nodes::plan_cache::PlanCache;
use crate::pipeline::{Node, NodeFuture, NodeIo, Rejection};

/// Runnable `clone_record` node.
pub(super) struct Cloner {
    /// Validated configuration.
    spec: Checked,
}

impl Cloner {
    /// Creates a cloner for `spec`.
    pub(super) fn new(spec: Checked) -> Self {
        Self { spec }
    }
}

/// Cached per-schema column index (for dynamic clone count) and output schema.
struct BatchPlan {
    /// Column index of `nr_clones_field`, when dynamic.
    count_col: Option<usize>,
    /// Output schema with optional flag and num columns appended.
    out_schema: SchemaRef,
}

impl Node for Cloner {
    /// Clones each incoming batch according to `spec` and routes negative counts to the error link.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let mut plans: PlanCache<BatchPlan> = PlanCache::default();
            while let Some(batch) = io.input.recv().await {
                if batch.num_rows() == 0 {
                    continue;
                }
                let plan =
                    plans.get(batch.schema_ref(), |schema| build_plan(&self.spec, schema))?;
                let (out, rejections) = clone_batch(&self.spec, &batch, plan)?;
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

/// Validates schema and constructs the output schema once per input schema shape.
fn build_plan(spec: &Checked, schema: &Schema) -> Result<BatchPlan, Diagnostic> {
    let count_col = match &spec.count {
        CloneCount::Fixed(_) => None,
        CloneCount::Field(name) => {
            let idx = find_field(schema, name, KeyPath::root().key("nr_clones_field"))?;
            if !matches!(
                schema.field(idx).data_type(),
                DataType::Int64 | DataType::Int32 | DataType::Int16 | DataType::Int8
            ) {
                return Err(Diagnostic::error(format!(
                    "Field \"{name}\" must be an integer for \"nr_clones_field\"."
                ))
                .with_detail(format!("found {}", schema.field(idx).data_type()))
                .at_path(KeyPath::root().key("nr_clones_field")));
            }
            Some(idx)
        }
    };

    let mut fields: Vec<Field> = schema.fields().iter().map(|f| f.as_ref().clone()).collect();
    if let Some(ref f) = spec.clone_flag_field {
        if schema.field_with_name(f).is_ok() {
            return Err(Diagnostic::error(format!(
                "The records already have a field \"{f}\". Pick another \"clone_flag_field\"."
            ))
            .at_path(KeyPath::root().key("clone_flag_field")));
        }
        fields.push(Field::new(f, DataType::Boolean, false));
    }
    if let Some(ref n) = spec.clone_num_field {
        if schema.field_with_name(n).is_ok() {
            return Err(Diagnostic::error(format!(
                "The records already have a field \"{n}\". Pick another \"clone_num_field\"."
            ))
            .at_path(KeyPath::root().key("clone_num_field")));
        }
        fields.push(Field::new(n, DataType::Int64, false));
    }

    Ok(BatchPlan {
        count_col,
        out_schema: Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone())),
    })
}

/// Expands `batch` using `arrow_select::take`, returning `(output, rejections)`.
fn clone_batch(
    spec: &Checked,
    batch: &RecordBatch,
    plan: &BatchPlan,
) -> Result<(RecordBatch, Vec<Rejection>), Diagnostic> {
    let rows = batch.num_rows();
    let mut take_indices: Vec<u32> = Vec::with_capacity(rows);
    let mut flags: Option<Vec<bool>> = spec.clone_flag_field.as_ref().map(|_| Vec::new());
    let mut nums: Option<Vec<i64>> = spec.clone_num_field.as_ref().map(|_| Vec::new());
    let mut rejections = Vec::new();

    for row in 0..rows {
        let nr = match (&spec.count, plan.count_col) {
            (CloneCount::Fixed(n), _) => *n,
            (CloneCount::Field(fname), Some(ci)) => match read_i64(batch.column(ci), row) {
                None => 0,
                Some(v) if v < 0 => {
                    rejections.push(
                        Rejection::new(
                            row,
                            "bad_value",
                            format!("Clone count {v} in \"{fname}\" must not be negative."),
                        )
                        .on_field(fname),
                    );
                    continue;
                }
                Some(v) => usize::try_from(v).unwrap_or(0),
            },
            _ => 0,
        };
        let row_u32 = u32::try_from(row).expect("batch fits u32");
        for copy_idx in 0..=nr {
            take_indices.push(row_u32);
            if let Some(ref mut f) = flags {
                f.push(copy_idx > 0);
            }
            if let Some(ref mut n) = nums {
                n.push(i64::try_from(copy_idx).expect("clone_num fits i64"));
            }
        }
    }

    if take_indices.is_empty() {
        let empty = RecordBatch::new_empty(plan.out_schema.clone());
        return Ok((empty, rejections));
    }

    let idx = UInt32Array::from(take_indices);
    let mut cols: Vec<ArrayRef> = Vec::with_capacity(plan.out_schema.fields().len());
    for col in batch.columns() {
        cols.push(take(col.as_ref(), &idx, None).map_err(arrow_problem)?);
    }
    if let Some(f) = flags {
        cols.push(Arc::new(BooleanArray::from(f)) as ArrayRef);
    }
    if let Some(n) = nums {
        cols.push(Arc::new(Int64Array::from(n)) as ArrayRef);
    }
    let out = RecordBatch::try_new(plan.out_schema.clone(), cols).map_err(arrow_problem)?;
    Ok((out, rejections))
}

/// Reads a signed integer at `row` from an integer Arrow array.
fn read_i64(col: &ArrayRef, row: usize) -> Option<i64> {
    if col.is_null(row) {
        return None;
    }
    match col.data_type() {
        DataType::Int64 => Some(col.as_primitive::<Int64Type>().value(row)),
        DataType::Int32 => Some(i64::from(
            col.as_primitive::<arrow_array::types::Int32Type>()
                .value(row),
        )),
        DataType::Int16 => Some(i64::from(
            col.as_primitive::<arrow_array::types::Int16Type>()
                .value(row),
        )),
        DataType::Int8 => Some(i64::from(
            col.as_primitive::<arrow_array::types::Int8Type>()
                .value(row),
        )),
        _ => None,
    }
}
