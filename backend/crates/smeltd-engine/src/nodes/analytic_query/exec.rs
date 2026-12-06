//! Streaming partition-at-a-time execution for [`super::AnalyticQuery`].

use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch, UInt32Array};
use arrow_row::{RowConverter, SortField};
use arrow_schema::{Field, Schema, SchemaRef};
use arrow_select::concat::concat_batches;
use arrow_select::take::take;
use smeltd_core::{Diagnostic, KeyPath};

use super::{AnalyticOp, Checked};
use crate::nodes::file_read::arrow_problem;
use crate::nodes::keys::find as find_field;
use crate::pipeline::{Node, NodeFuture, NodeIo};

/// Runnable `analytic_query` node.
pub(super) struct Runner {
    /// Validated configuration.
    spec: Checked,
}

impl Runner {
    /// Creates an analytic query runner for `spec`.
    pub(super) fn new(spec: Checked) -> Self {
        Self { spec }
    }
}

/// Resolved column indices and output schema for the stream.
struct Plan {
    /// Partition key column indices.
    group_indices: Vec<usize>,
    /// Subject column index per query.
    subject_indices: Vec<usize>,
    /// Output Arrow schema (incoming columns + analytic columns).
    out_schema: SchemaRef,
    /// Row converter for comparing partition keys (when `group` is non-empty).
    converter: Option<RowConverter>,
}

impl Node for Runner {
    /// Buffers one contiguous partition at a time and emits analytic columns.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let mut plan: Option<Plan> = None;
            let mut pending: Vec<RecordBatch> = Vec::new();
            let mut current_key: Option<Vec<u8>> = None;

            while let Some(batch) = io.input.recv().await {
                if batch.num_rows() == 0 {
                    continue;
                }
                let p = match plan {
                    Some(ref p) => p,
                    None => {
                        let built = build_plan(&self.spec, batch.schema_ref())?;
                        plan.insert(built)
                    }
                };

                if let Some(ref conv) = p.converter {
                    let key_cols: Vec<ArrayRef> = p
                        .group_indices
                        .iter()
                        .map(|&i| batch.column(i).clone())
                        .collect();
                    let rows = conv.convert_columns(&key_cols).map_err(arrow_problem)?;
                    let mut start = 0usize;
                    for row in 0..batch.num_rows() {
                        let row_val = rows.row(row);
                        let key = row_val.as_ref();
                        match current_key.as_deref() {
                            None => {
                                current_key = Some(key.to_vec());
                            }
                            Some(cur) if cur != key => {
                                if row > start {
                                    pending.push(batch.slice(start, row - start));
                                }
                                if !flush(&self.spec, p, &mut pending, &mut io).await? {
                                    return Ok(());
                                }
                                current_key = Some(key.to_vec());
                                start = row;
                            }
                            Some(_) => {}
                        }
                    }
                    if start < batch.num_rows() {
                        pending.push(batch.slice(start, batch.num_rows() - start));
                    }
                } else {
                    pending.push(batch);
                }
            }

            if let Some(ref p) = plan {
                let _ = flush(&self.spec, p, &mut pending, &mut io).await?;
            }
            Ok(())
        })
    }
}

/// Validates input schema and resolves group/subject column indices.
fn build_plan(spec: &Checked, schema: &SchemaRef) -> Result<Plan, Diagnostic> {
    let mut group_indices = Vec::with_capacity(spec.group.len());
    let mut sort_fields = Vec::with_capacity(spec.group.len());
    for (i, g) in spec.group.iter().enumerate() {
        let idx = find_field(schema, g, KeyPath::root().key("group").index(i))?;
        group_indices.push(idx);
        sort_fields.push(SortField::new(schema.field(idx).data_type().clone()));
    }

    let mut out_fields: Vec<Field> = schema
        .fields()
        .iter()
        .map(|f| f.as_ref().clone().with_nullable(true))
        .collect();
    let mut subject_indices = Vec::with_capacity(spec.queries.len());
    for (i, q) in spec.queries.iter().enumerate() {
        let at = KeyPath::root().key("queries").index(i);
        if schema.field_with_name(&q.name).is_ok() {
            return Err(Diagnostic::error(format!(
                "The records already have a field \"{}\". Pick another query \"name\".",
                q.name
            ))
            .at_path(at.key("name")));
        }
        let sidx = find_field(schema, &q.subject, at.key("subject"))?;
        subject_indices.push(sidx);
        // Analytic outputs are always nullable (lead/lag produce null at boundaries).
        out_fields.push(Field::new(
            &q.name,
            schema.field(sidx).data_type().clone(),
            true,
        ));
    }

    let converter = if sort_fields.is_empty() {
        None
    } else {
        Some(RowConverter::new(sort_fields).map_err(arrow_problem)?)
    };

    Ok(Plan {
        group_indices,
        subject_indices,
        out_schema: Arc::new(Schema::new_with_metadata(
            out_fields,
            schema.metadata().clone(),
        )),
        converter,
    })
}

/// Concatenates one finished partition, computes every analytic column, and sends it.
async fn flush(
    spec: &Checked,
    plan: &Plan,
    pending: &mut Vec<RecordBatch>,
    io: &mut NodeIo,
) -> Result<bool, Diagnostic> {
    if pending.is_empty() {
        return Ok(true);
    }
    let batch = if pending.len() == 1 {
        pending.pop().expect("len is 1")
    } else {
        let nullable_fields: Vec<Field> = pending[0]
            .schema()
            .fields()
            .iter()
            .map(|f| f.as_ref().clone().with_nullable(true))
            .collect();
        let schema = Arc::new(Schema::new_with_metadata(
            nullable_fields,
            pending[0].schema().metadata().clone(),
        ));
        let combined = concat_batches(&schema, pending.iter()).map_err(arrow_problem)?;
        pending.clear();
        combined
    };

    let n = batch.num_rows();
    if n == 0 {
        return Ok(true);
    }
    let mut cols = batch.columns().to_vec();
    for (q, &sidx) in spec.queries.iter().zip(&plan.subject_indices) {
        let indices: UInt32Array = match q.op {
            AnalyticOp::Lag => (0..n)
                .map(|i| {
                    i.checked_sub(q.offset)
                        .map(|j| u32::try_from(j).expect("partition fits u32"))
                })
                .collect(),
            AnalyticOp::Lead => (0..n)
                .map(|i| {
                    i.checked_add(q.offset)
                        .filter(|&j| j < n)
                        .map(|j| u32::try_from(j).expect("partition fits u32"))
                })
                .collect(),
            AnalyticOp::First => UInt32Array::from(vec![0u32; n]),
            AnalyticOp::Last => {
                let last = u32::try_from(n - 1).expect("partition fits u32");
                UInt32Array::from(vec![last; n])
            }
        };
        let derived = take(batch.column(sidx).as_ref(), &indices, None).map_err(arrow_problem)?;
        cols.push(derived);
    }

    let out = RecordBatch::try_new(plan.out_schema.clone(), cols).map_err(arrow_problem)?;
    Ok(io.output.send(out).await)
}
