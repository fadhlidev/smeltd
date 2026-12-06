//! Combining incoming records with matched query rows into outgoing batches.

use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch, RecordBatchOptions, UInt32Array};
use arrow_schema::{Field, Schema, SchemaRef};
use arrow_select::take::take;
use smeltd_core::{Diagnostic, KeyPath};

use crate::nodes::file_read::arrow_problem;

/// Builds the combined output schema for `incoming` plus `right` (with
/// optional `prefix` on every right column), checking for clashing names.
///
/// # Errors
/// A returned query column has the same name as an incoming field.
pub(crate) fn output_schema(
    incoming: &Schema,
    right: &Schema,
    prefix: Option<&str>,
) -> Result<SchemaRef, Diagnostic> {
    let mut fields: Vec<Field> = incoming
        .fields()
        .iter()
        .map(|f| f.as_ref().clone())
        .collect();
    for f in right.fields() {
        let name = match prefix {
            Some(p) => format!("{p}{}", f.name()),
            None => f.name().clone(),
        };
        if incoming.field_with_name(&name).is_ok() {
            return Err(Diagnostic::error(format!(
                "The query returned a column \"{name}\", which the incoming records already have. Set \"prefix\" or alias the column in the SQL."
            ))
            .at_path(KeyPath::root().key("prefix")));
        }
        fields.push(f.as_ref().clone().with_name(name).with_nullable(true));
    }
    Ok(Arc::new(Schema::new_with_metadata(
        fields,
        incoming.metadata().clone(),
    )))
}

/// Joins the selected rows `picks` of `incoming` with `right` (which must
/// have `picks.len()` rows) into one outgoing batch.
///
/// # Errors
/// Clashing field names or an Arrow error.
pub(crate) fn combine(
    incoming: &RecordBatch,
    picks: &[u32],
    right: RecordBatch,
    prefix: Option<&str>,
) -> Result<RecordBatch, Diagnostic> {
    let schema = output_schema(incoming.schema_ref(), right.schema_ref(), prefix)?;
    let idx = UInt32Array::from(picks.to_vec());
    let mut cols: Vec<ArrayRef> = Vec::with_capacity(schema.fields().len());
    for c in incoming.columns() {
        cols.push(take(c.as_ref(), &idx, None).map_err(arrow_problem)?);
    }
    cols.extend(right.columns().iter().cloned());
    RecordBatch::try_new_with_options(
        schema,
        cols,
        &RecordBatchOptions::new().with_row_count(Some(picks.len())),
    )
    .map_err(arrow_problem)
}
