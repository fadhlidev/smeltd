//! Rejected records: what a node says about a record it could not handle, and
//! the batch that carries those records down an error link.
//!
//! A rejected batch keeps the record's own fields and adds three text fields,
//! [`ERROR_CODE`], [`ERROR_MESSAGE`] and [`ERROR_FIELD`]. A record rejected a
//! second time further down gets its error fields replaced, not duplicated.

use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch, StringArray, UInt32Array};
use arrow_schema::{DataType, Field, Schema};
use arrow_select::take::take;
use smeltd_core::Diagnostic;

/// Field holding a short, stable reason id (e.g. `bad_value`).
pub const ERROR_CODE: &str = "error_code";
/// Field holding the reason, worded for the user.
pub const ERROR_MESSAGE: &str = "error_message";
/// Field holding the name of the field at fault, null when no single field is.
pub const ERROR_FIELD: &str = "error_field";

/// One record a node could not handle. Built only on the error path, so the
/// owned strings are fine.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Rejection {
    /// Row of the record within the batch the node received.
    pub row: usize,
    /// Short, stable reason id, for branching on downstream.
    pub code: String,
    /// Reason worded for the user.
    pub message: String,
    /// Field at fault, if one is.
    pub field: Option<String>,
}

impl Rejection {
    /// Rejection of `row` with a reason `code` and a user-facing `message`.
    pub fn new(row: usize, code: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            row,
            code: code.into(),
            message: message.into(),
            field: None,
        }
    }

    /// Names the field at fault.
    #[must_use]
    pub fn on_field(mut self, field: impl Into<String>) -> Self {
        self.field = Some(field.into());
        self
    }
}

/// Picks the rejected rows out of `batch` and adds the error fields.
///
/// # Errors
/// When a rejection points past the batch (a bug in the node), or Arrow
/// refuses the new batch.
pub(crate) fn rejected_batch(
    batch: &RecordBatch,
    rows: &[Rejection],
) -> Result<RecordBatch, Diagnostic> {
    if let Some(r) = rows.iter().find(|r| r.row >= batch.num_rows()) {
        return Err(
            Diagnostic::error("This node rejected a record that does not exist.").with_detail(
                format!(
                    "row {} rejected, but the batch has {} rows",
                    r.row,
                    batch.num_rows()
                ),
            ),
        );
    }
    let indices: UInt32Array = rows
        .iter()
        // Rows are below `num_rows`, which Arrow keeps within u32 for take indices.
        .map(|r| u32::try_from(r.row).unwrap_or(u32::MAX))
        .collect();
    // Drop error fields from an earlier rejection, so the new ones replace them.
    // Columns are taken one by one: the error fields added below give the
    // result a row count even when the records have no fields.
    let is_error_field = |name: &str| [ERROR_CODE, ERROR_MESSAGE, ERROR_FIELD].contains(&name);
    let schema = batch.schema();
    let mut fields: Vec<Arc<Field>> = Vec::with_capacity(schema.fields().len() + 3);
    let mut columns: Vec<ArrayRef> = Vec::with_capacity(fields.capacity());
    for (f, c) in schema.fields().iter().zip(batch.columns()) {
        if !is_error_field(f.name()) {
            fields.push(f.clone());
            columns.push(take(c, &indices, None).map_err(arrow_problem)?);
        }
    }
    let text = |name: &str, values: StringArray| {
        (
            Arc::new(Field::new(name, DataType::Utf8, true)),
            Arc::new(values) as ArrayRef,
        )
    };
    for (f, c) in [
        text(
            ERROR_CODE,
            rows.iter().map(|r| Some(r.code.as_str())).collect(),
        ),
        text(
            ERROR_MESSAGE,
            rows.iter().map(|r| Some(r.message.as_str())).collect(),
        ),
        text(
            ERROR_FIELD,
            rows.iter().map(|r| r.field.as_deref()).collect(),
        ),
    ] {
        fields.push(f);
        columns.push(c);
    }
    let schema = Schema::new_with_metadata(fields, schema.metadata().clone());
    RecordBatch::try_new(Arc::new(schema), columns).map_err(arrow_problem)
}

/// Failure for a node that rejected records but has no error link: names the
/// count and the first problem, so the user sees why the run stopped.
pub(crate) fn uncaught(rows: &[Rejection]) -> Diagnostic {
    let first = &rows[0];
    let count = match rows.len() {
        1 => "1 record failed".to_owned(),
        n => format!("{n} records failed"),
    };
    let mut detail = format!("error_code={}", first.code);
    if let Some(f) = &first.field {
        detail.push_str(&format!(", error_field={f}"));
    }
    detail.push_str(&format!(", row {} of the batch", first.row));
    Diagnostic::error(format!(
        "{count} and there is no error link to catch them. First problem: {}",
        first.message
    ))
    .with_detail(detail)
}

/// Wraps an Arrow error. Only reachable through a bug, so the summary is generic.
fn arrow_problem(e: arrow_schema::ArrowError) -> Diagnostic {
    Diagnostic::error("This node could not pass on its rejected records.")
        .with_detail(e.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// One rejection reads "1 record", and a missing field leaves it out of the detail.
    #[test]
    fn uncaught_single_record() {
        let d = uncaught(&[Rejection::new(4, "too_big", "over the limit")]);
        assert_eq!(
            d.summary,
            "1 record failed and there is no error link to catch them. First problem: over the limit"
        );
        assert_eq!(
            d.detail.as_deref(),
            Some("error_code=too_big, row 4 of the batch")
        );
    }

    /// Keeps the schema's metadata (logical types travel there).
    /// Records without fields can still be rejected.
    #[test]
    fn rejects_from_batches_without_fields() {
        let options = arrow_array::RecordBatchOptions::new().with_row_count(Some(3));
        let empty = RecordBatch::try_new_with_options(Arc::new(Schema::empty()), vec![], &options)
            .expect("batch");
        let out = rejected_batch(&empty, &[Rejection::new(1, "odd", "odd row")]).expect("rejects");
        assert_eq!(out.num_rows(), 1);
        assert_eq!(out.num_columns(), 3);
    }

    #[test]
    fn keeps_schema_metadata() {
        let col: ArrayRef = Arc::new(StringArray::from(vec!["a", "b"]));
        let schema = Schema::new_with_metadata(
            vec![Field::new("s", DataType::Utf8, true)],
            std::collections::HashMap::from([("k".to_owned(), "v".to_owned())]),
        );
        let b = RecordBatch::try_new(Arc::new(schema), vec![col]).expect("batch");
        let out = rejected_batch(&b, &[Rejection::new(1, "c", "m")]).expect("rejected");
        assert_eq!(
            out.schema().metadata().get("k").map(String::as_str),
            Some("v")
        );
        assert_eq!(out.num_rows(), 1);
    }
}
