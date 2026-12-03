//! The pairing itself: the fields of a `main` record followed by those of an
//! `other` record, for every pair, in batches of at most [`BATCH_ROWS`].

use std::ops::Range;
use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch, RecordBatchOptions, UInt32Array};
use arrow_schema::{Field, Schema, SchemaRef};
use arrow_select::take::take;
use smeltd_core::{Diagnostic, KeyPath};

use crate::pipeline::BATCH_ROWS;

/// Outgoing fields for one set of `main` fields.
pub(super) struct Plan {
    /// Main fields, then the other fields.
    schema: SchemaRef,
}

impl Plan {
    /// Binds the `main` fields to the (already prefixed) `other` fields.
    ///
    /// # Errors
    /// An `other` field named like a `main` one.
    pub(super) fn new(main: &Schema, other: &Schema, prefixed: bool) -> Result<Self, Diagnostic> {
        if let Some(f) = other
            .fields()
            .iter()
            .find(|f| main.field_with_name(f.name()).is_ok())
        {
            let advice = if prefixed {
                "Pick another \"other_prefix\"."
            } else {
                "Set \"other_prefix\" to rename the other fields."
            };
            return Err(Diagnostic::error(format!(
                "Both inputs have a field \"{}\". {advice}",
                f.name()
            ))
            .at_path(KeyPath::root().key("other_prefix")));
        }
        let fields: Vec<Field> = main
            .fields()
            .iter()
            .chain(other.fields())
            .map(|f| f.as_ref().clone())
            .collect();
        Ok(Self {
            schema: Arc::new(Schema::new_with_metadata(fields, main.metadata().clone())),
        })
    }

    /// Outgoing fields.
    pub(super) fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    /// The pairs of `main` and `other`, main record by main record, as
    /// ranges of at most [`BATCH_ROWS`] pair numbers for [`Plan::pairs`].
    pub(super) fn chunks(
        main: &RecordBatch,
        other: &RecordBatch,
    ) -> impl Iterator<Item = Range<usize>> {
        let total = main.num_rows().saturating_mul(other.num_rows());
        (0..total)
            .step_by(BATCH_ROWS)
            .map(move |start| start..(start + BATCH_ROWS).min(total))
    }

    /// Pairs number `range` of `main` × `other`: pair `k` joins main record
    /// `k / n` with other record `k % n`, `n` being the other record count.
    ///
    /// # Errors
    /// More other records than a batch index holds, or Arrow refusing the
    /// columns; neither expected.
    pub(super) fn pairs(
        &self,
        main: &RecordBatch,
        other: &RecordBatch,
        range: Range<usize>,
    ) -> Result<RecordBatch, Diagnostic> {
        let n = other.num_rows();
        let len = range.len();
        let (mut m, mut o) = (range.start / n, range.start % n);
        let mut mains = Vec::with_capacity(len);
        let mut others = Vec::with_capacity(len);
        for _ in 0..len {
            mains.push(index(m)?);
            others.push(index(o)?);
            o += 1;
            if o == n {
                o = 0;
                m += 1;
            }
        }
        let (mains, others) = (UInt32Array::from(mains), UInt32Array::from(others));
        let mut columns: Vec<ArrayRef> = Vec::with_capacity(self.schema.fields().len());
        for c in main.columns() {
            columns.push(take(c, &mains, None).map_err(failed)?);
        }
        for c in other.columns() {
            columns.push(take(c, &others, None).map_err(failed)?);
        }
        RecordBatch::try_new_with_options(
            self.schema.clone(),
            columns,
            &RecordBatchOptions::new().with_row_count(Some(len)),
        )
        .map_err(failed)
    }
}

/// `at` as a batch index.
///
/// # Errors
/// `at` beyond `u32`: billions of held records, past any memory limit.
fn index(at: usize) -> Result<u32, Diagnostic> {
    u32::try_from(at).map_err(|_| {
        Diagnostic::error("Too many \"other\" records to pair. Lower the record count first.")
    })
}

/// `b` with every field name prefixed by `prefix`, if any.
///
/// # Errors
/// Arrow refusing the renamed fields; not expected.
pub(super) fn rename(b: &RecordBatch, prefix: Option<&str>) -> Result<RecordBatch, Diagnostic> {
    let Some(prefix) = prefix else {
        return Ok(b.clone());
    };
    let schema = b.schema();
    let fields: Vec<Field> = schema
        .fields()
        .iter()
        .map(|f| {
            f.as_ref()
                .clone()
                .with_name(format!("{prefix}{}", f.name()))
        })
        .collect();
    let renamed = Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()));
    RecordBatch::try_new_with_options(
        renamed,
        b.columns().to_vec(),
        &RecordBatchOptions::new().with_row_count(Some(b.num_rows())),
    )
    .map_err(failed)
}

/// Arrow errors: not expected once the plan is built.
fn failed(e: impl std::fmt::Display) -> Diagnostic {
    Diagnostic::error("The records could not be paired.").with_detail(e.to_string())
}
