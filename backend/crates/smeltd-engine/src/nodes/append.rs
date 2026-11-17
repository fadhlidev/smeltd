//! Appending computed fields after the incoming ones, shared by every node
//! that adds fields (`add_constants`, `add_sequence`, ...).

use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch, RecordBatchOptions};
use arrow_schema::{Field, Schema, SchemaRef};
use smeltd_core::{Diagnostic, KeyPath};

/// A field a node appends, and where its name is written in the config.
pub(crate) struct NewField {
    /// Output field.
    pub field: Field,
    /// Config path of its name, for clashes with incoming fields.
    pub at: KeyPath,
}

/// Appends fixed new fields to batches; the output layout is worked out once
/// per set of incoming fields.
pub(crate) struct Appender {
    /// Fields to append, in order.
    fields: Vec<NewField>,
    /// Incoming and output fields of the last layout.
    layout: Option<(SchemaRef, SchemaRef)>,
}

impl Appender {
    /// Appender of `fields`.
    pub fn new(fields: Vec<NewField>) -> Self {
        Self {
            fields,
            layout: None,
        }
    }

    /// `batch` followed by `columns` (one per new field, `batch.num_rows()`
    /// long). Incoming columns are shared, not copied.
    ///
    /// # Errors
    /// A new field named like an incoming one (at its config path), or Arrow
    /// refusing the columns (a bug in the calling node).
    pub fn append(
        &mut self,
        batch: &RecordBatch,
        columns: impl IntoIterator<Item = ArrayRef>,
    ) -> Result<RecordBatch, Diagnostic> {
        let output = self.output(batch.schema_ref())?;
        let mut all = batch.columns().to_vec();
        all.extend(columns);
        let options = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
        RecordBatch::try_new_with_options(output, all, &options).map_err(|e| {
            Diagnostic::error("The new fields could not be added.").with_detail(e.to_string())
        })
    }

    /// Output fields for `input`, reusing the last layout when it fits.
    fn output(&mut self, input: &SchemaRef) -> Result<SchemaRef, Diagnostic> {
        if let Some((i, o)) = &self.layout
            && (Arc::ptr_eq(i, input) || **i == **input)
        {
            return Ok(o.clone());
        }
        let mut fields: Vec<Field> = input.fields().iter().map(|f| f.as_ref().clone()).collect();
        for n in &self.fields {
            if input.field_with_name(n.field.name()).is_ok() {
                return Err(Diagnostic::error(format!(
                    "The records already have a field \"{}\".",
                    n.field.name()
                ))
                .with_detail("pick another name, or drop the field first with select_values")
                .at_path(n.at.clone()));
            }
            fields.push(n.field.clone());
        }
        let output = Arc::new(Schema::new_with_metadata(fields, input.metadata().clone()));
        self.layout = Some((input.clone(), output.clone()));
        Ok(output)
    }
}

#[cfg(test)]
mod tests {
    use arrow_array::Int64Array;
    use arrow_schema::DataType;

    use super::*;

    /// Batch with integer field `n`.
    fn batch() -> RecordBatch {
        let n: ArrayRef = Arc::new(Int64Array::from(vec![1, 2]));
        RecordBatch::try_from_iter([("n", n)]).expect("batch")
    }

    /// Appender of one integer field named `name`.
    fn appender(name: &str) -> Appender {
        Appender::new(vec![NewField {
            field: Field::new(name, DataType::Int64, true),
            at: KeyPath::root().key("field"),
        }])
    }

    /// Appends after the incoming fields and reuses the layout.
    #[test]
    fn appends_and_reuses_layout() {
        let mut a = appender("m");
        let col: ArrayRef = Arc::new(Int64Array::from(vec![5, 6]));
        let input = batch();
        let one = a.append(&input, [col.clone()]).expect("appends");
        let two = a.append(&batch(), [col]).expect("appends");
        assert_eq!(one.schema().field(1).name(), "m");
        assert!(Arc::ptr_eq(&one.schema(), &two.schema()));
        assert!(
            Arc::ptr_eq(one.column(0), input.column(0)),
            "incoming not copied"
        );
    }

    /// A name clash points at the config.
    #[test]
    fn clash_fails() {
        let col: ArrayRef = Arc::new(Int64Array::from(vec![5, 6]));
        let d = appender("n").append(&batch(), [col]).expect_err("clash");
        assert_eq!(d.summary, "The records already have a field \"n\".");
        assert_eq!(
            d.location.path.map(|p| p.to_string()).as_deref(),
            Some("field")
        );
    }

    /// Wrong column lengths come back as an error, not a panic.
    #[test]
    fn bad_columns_fail() {
        let col: ArrayRef = Arc::new(Int64Array::from(vec![5]));
        let d = appender("m").append(&batch(), [col]).expect_err("short");
        assert_eq!(d.summary, "The new fields could not be added.");
    }
}
