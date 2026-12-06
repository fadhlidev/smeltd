//! Fields of the merge: where the sort keys sit, how every input stream lines
//! up with the first one, and how outgoing batches are built from picked or
//! sliced records.

use std::sync::Arc;

use arrow_array::{Array, ArrayRef, RecordBatch, RecordBatchOptions, new_empty_array};
use arrow_row::{RowConverter, Rows, SortField};
use arrow_schema::{Field, Schema, SchemaRef, SortOptions};
use arrow_select::interleave::interleave;
use smeltd_core::{Diagnostic, KeyPath};

use crate::nodes::keys::find;
use crate::nodes::sort::{Nulls, Order, SortKey};

/// Fields of the merge, bound to the fields of the first records seen.
pub(super) struct Layout {
    /// Fields every input must have, in order.
    base: SchemaRef,
    /// Name of the input that established `base`, for mismatch messages.
    first_name: Box<str>,
    /// Outgoing fields: the base ones, nullable so any input's nulls fit.
    out: SchemaRef,
    /// Positions of the sort key fields in `base`.
    keys_at: Vec<usize>,
    /// Encodes keys so bytes sort in the configured order across every input.
    keys: RowConverter,
}

impl Layout {
    /// Binds `keys` to `base`, the fields of the first records seen from
    /// `first_name`.
    ///
    /// # Errors
    /// A key names no field, or a key type can't be compared.
    pub(super) fn new(
        base: &SchemaRef,
        first_name: Box<str>,
        keys: &[SortKey],
    ) -> Result<Self, Diagnostic> {
        let mut keys_at = Vec::with_capacity(keys.len());
        let mut sort_fields = Vec::with_capacity(keys.len());
        for (i, key) in keys.iter().enumerate() {
            let idx = find(
                base,
                &key.name,
                KeyPath::root().key("fields").index(i).key("name"),
            )?;
            keys_at.push(idx);
            let options =
                SortOptions::new(key.order == Order::Descending, key.nulls == Nulls::First);
            sort_fields.push(SortField::new_with_options(
                base.field(idx).data_type().clone(),
                options,
            ));
        }
        let converter = RowConverter::new(sort_fields).map_err(|e| {
            Diagnostic::error("The sort key fields can't be compared.").with_detail(e.to_string())
        })?;
        let fields: Vec<Field> = base
            .fields()
            .iter()
            .map(|f| f.as_ref().clone().with_nullable(true))
            .collect();
        let out = Arc::new(Schema::new_with_metadata(fields, base.metadata().clone()));
        Ok(Self {
            base: base.clone(),
            first_name,
            out,
            keys_at,
            keys: converter,
        })
    }

    /// Outgoing fields.
    pub(super) fn out(&self) -> &SchemaRef {
        &self.out
    }

    /// Empty columns of the base fields, standing in for a stream whose
    /// records ran out.
    pub(super) fn empty(&self) -> Vec<ArrayRef> {
        self.base
            .fields()
            .iter()
            .map(|f| new_empty_array(f.data_type()))
            .collect()
    }

    /// Positions in `other` (records of input `side`) of each base field, so
    /// every batch of every stream lines up with the first one.
    ///
    /// # Errors
    /// `other` lacks a base field, has an extra field, or a type differs.
    pub(super) fn projection(&self, other: &Schema, side: &str) -> Result<Vec<usize>, Diagnostic> {
        let mut at = Vec::with_capacity(self.base.fields().len());
        for f in self.base.fields() {
            let Ok(i) = other.index_of(f.name()) else {
                return Err(unlike(format!(
                    "The input from \"{side}\" has no field \"{}\".",
                    f.name()
                )));
            };
            let t = other.field(i).data_type();
            if t != f.data_type() {
                return Err(unlike(format!(
                    "\"{}\" is {t} on the input from \"{side}\" but {} on the input from \"{}\".",
                    f.name(),
                    f.data_type(),
                    self.first_name
                )));
            }
            at.push(i);
        }
        if let Some(extra) = other
            .fields()
            .iter()
            .find(|f| self.base.field_with_name(f.name()).is_err())
        {
            return Err(unlike(format!(
                "The input from \"{side}\" has a field \"{}\" the input from \"{}\" lacks.",
                extra.name(),
                self.first_name
            )));
        }
        Ok(at)
    }

    /// Encodes the sort keys of every record of `columns` (base fields, in
    /// order) so their bytes sort in the configured order.
    ///
    /// # Errors
    /// Arrow refusing the columns; not expected once the fields are checked.
    pub(super) fn encode(&self, columns: &[ArrayRef]) -> Result<Rows, Diagnostic> {
        let key_cols: Vec<ArrayRef> = self.keys_at.iter().map(|&i| columns[i].clone()).collect();
        self.keys.convert_columns(&key_cols).map_err(failed)
    }

    /// Builds an outgoing batch by interleaving `picks` (`(stream, row)`)
    /// from the current columns of every stream.
    ///
    /// # Errors
    /// Arrow refusing the columns; not expected.
    pub(super) fn build(
        &self,
        streams: &[super::stream::Stream],
        picks: &[(usize, usize)],
    ) -> Result<RecordBatch, Diagnostic> {
        let num_cols = self.out.fields().len();
        let mut columns = Vec::with_capacity(num_cols);
        let mut refs: Vec<&dyn Array> = Vec::with_capacity(streams.len());
        for col in 0..num_cols {
            refs.clear();
            for s in streams {
                refs.push(s.columns()[col].as_ref());
            }
            columns.push(interleave(&refs, picks).map_err(failed)?);
        }
        RecordBatch::try_new_with_options(
            self.out.clone(),
            columns,
            &RecordBatchOptions::new().with_row_count(Some(picks.len())),
        )
        .map_err(failed)
    }

    /// Builds an outgoing batch by zero-copy slicing `offset..offset + len`
    /// from a single stream's projected columns.
    ///
    /// # Errors
    /// Arrow refusing the columns; not expected.
    pub(super) fn slice(
        &self,
        columns: &[ArrayRef],
        offset: usize,
        len: usize,
    ) -> Result<RecordBatch, Diagnostic> {
        let sliced: Vec<ArrayRef> = columns.iter().map(|c| c.slice(offset, len)).collect();
        RecordBatch::try_new_with_options(
            self.out.clone(),
            sliced,
            &RecordBatchOptions::new().with_row_count(Some(len)),
        )
        .map_err(failed)
    }
}

/// Two inputs don't have the same fields.
fn unlike(summary: String) -> Diagnostic {
    Diagnostic::error(summary).with_detail("all inputs need the same field names and types")
}

/// Arrow errors: not expected once the layout is built.
fn failed(e: impl std::fmt::Display) -> Diagnostic {
    Diagnostic::error("The records could not be merged.").with_detail(e.to_string())
}
