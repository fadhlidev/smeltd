//! Fields holding one value read when a node starts, sent as one record when
//! the node has no input or appended to every incoming record otherwise.
//! Shared by `get_system_info` and `get_variables`.

use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch, RecordBatchOptions, UInt32Array};
use arrow_schema::Schema;
use smeltd_core::Diagnostic;

use super::append::{Appender, NewField};
use crate::pipeline::{BATCH_ROWS, NodeIo};

/// Fixed values stamped on records.
pub(crate) struct Stamp {
    /// Each value as a one-row column, to grow from.
    values: Vec<ArrayRef>,
    /// Each value repeated as many times as the largest batch seen.
    columns: Vec<ArrayRef>,
    /// Appends them after the incoming fields.
    appender: Appender,
}

impl Stamp {
    /// Stamp of `fields`, whose values are the matching one-row columns.
    ///
    /// # Errors
    /// Arrow refusing to repeat a value (a bug in the calling node).
    pub fn new(fields: Vec<(NewField, ArrayRef)>) -> Result<Self, Diagnostic> {
        let (new, values): (Vec<_>, Vec<_>) = fields.into_iter().unzip();
        let columns = values
            .iter()
            .map(|v| repeat(v, BATCH_ROWS))
            .collect::<Result<_, _>>()?;
        Ok(Self {
            values,
            columns,
            appender: Appender::new(new),
        })
    }

    /// `batch` with the values appended, sharing its columns. Nothing is
    /// allocated per batch except for batches larger than any seen so far.
    ///
    /// # Errors
    /// A stamped field named like an incoming one, at its config path.
    pub fn add(&mut self, batch: &RecordBatch) -> Result<RecordBatch, Diagnostic> {
        let rows = batch.num_rows();
        for (v, column) in self.values.iter().zip(&mut self.columns) {
            if column.len() < rows {
                *column = repeat(v, rows)?;
            }
        }
        let sliced: Vec<_> = self.columns.iter().map(|c| c.slice(0, rows)).collect();
        self.appender.append(batch, sliced)
    }

    /// Runs the node: one stamped record without input, else every incoming
    /// batch stamped, until downstream stops listening.
    ///
    /// # Errors
    /// See [`Stamp::add`].
    pub async fn run(mut self, mut io: NodeIo) -> Result<(), Diagnostic> {
        if io.input.is_source() {
            io.output.send(self.add(&one_empty_record())?).await;
            return Ok(());
        }
        while let Some(batch) = io.input.recv().await {
            if !io.output.send(self.add(&batch)?).await {
                break;
            }
        }
        Ok(())
    }
}

impl Stamp {
    /// One record holding just the stamped values (e.g. for a task that
    /// checks variables).
    ///
    /// # Errors
    /// Arrow refusing the batch (a bug).
    pub fn record(self) -> Result<RecordBatch, Diagnostic> {
        self.on(&one_empty_record())
    }

    /// `batch` (one record, say) with the values appended.
    ///
    /// # Errors
    /// See [`Stamp::add`].
    pub fn on(mut self, batch: &RecordBatch) -> Result<RecordBatch, Diagnostic> {
        self.add(batch)
    }
}

/// A batch of one record without fields.
fn one_empty_record() -> RecordBatch {
    let options = RecordBatchOptions::new().with_row_count(Some(1));
    RecordBatch::try_new_with_options(Arc::new(Schema::empty()), Vec::new(), &options)
        .expect("a fieldless batch with a row count is always valid")
}

/// The first value of `value` repeated `rows` times.
///
/// # Errors
/// Arrow refusing the take (a bug).
fn repeat(value: &ArrayRef, rows: usize) -> Result<ArrayRef, Diagnostic> {
    let rows = u32::try_from(rows).unwrap_or(u32::MAX) as usize;
    let indices = UInt32Array::from(vec![0; rows]);
    arrow_select::take::take(value.as_ref(), &indices, None).map_err(|e| {
        Diagnostic::error("The value could not be repeated.").with_detail(e.to_string())
    })
}

#[cfg(test)]
mod tests {
    use arrow_array::{Array, Int64Array, StringArray};
    use arrow_schema::{DataType, Field};
    use smeltd_core::KeyPath;

    use super::*;

    /// A stamp of one text field `tag` = `x`.
    fn stamp() -> Stamp {
        let field = NewField {
            field: Field::new("tag", DataType::Utf8, true),
            at: KeyPath::root().key("fields").index(0).key("name"),
        };
        let value: ArrayRef = Arc::new(StringArray::from(vec!["x"]));
        Stamp::new(vec![(field, value)]).expect("stamp")
    }

    /// Every record gets the value; large batches grow the column, small ones
    /// share incoming columns.
    #[test]
    fn stamps_any_batch_size() {
        let mut s = stamp();
        for rows in [0, 3, BATCH_ROWS + 7, 2] {
            let n: ArrayRef = Arc::new(Int64Array::from_iter_values(0..rows as i64));
            let b = RecordBatch::try_from_iter([("n", n.clone())]).expect("batch");
            let out = s.add(&b).expect("add");
            assert_eq!(out.num_rows(), rows);
            assert!(Arc::ptr_eq(out.column(0), &n));
            let tag = out
                .column(1)
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("text");
            assert!(tag.iter().all(|t| t == Some("x")));
        }
    }

    /// A clash with an incoming field points at the stamped field's name.
    #[test]
    fn clash_points_at_the_name() {
        let tag: ArrayRef = Arc::new(StringArray::from(vec!["a"]));
        let b = RecordBatch::try_from_iter([("tag", tag)]).expect("batch");
        let d = stamp().add(&b).expect_err("clash");
        assert_eq!(
            d.location.path.map(|p| p.to_string()).as_deref(),
            Some("fields[0].name")
        );
    }

    /// The fieldless source record has exactly one row.
    #[test]
    fn source_record_has_one_row() {
        let b = one_empty_record();
        assert_eq!((b.num_rows(), b.num_columns()), (1, 0));
        let v: ArrayRef = Arc::new(Int64Array::from(vec![Some(4)]));
        let r = repeat(&v, 3).expect("repeat");
        assert_eq!(r.len(), 3);
        assert_eq!(r.null_count(), 0);
    }
}
