//! Fields of the diff: where the keys and compared values sit, how both
//! sides line up, and how outgoing batches are built from picked records.

use std::sync::Arc;

use arrow_array::builder::StringBuilder;
use arrow_array::{Array, ArrayRef, RecordBatch, RecordBatchOptions, new_empty_array};
use arrow_row::{RowConverter, Rows, SortField};
use arrow_schema::{DataType, Field, Schema, SchemaRef, SortOptions};
use arrow_select::interleave::interleave;
use smeltd_core::{Diagnostic, KeyPath};

use super::MergeDiffConfig;
use crate::nodes::keys::find;

/// Order both inputs must be in: ascending, nulls last (`sort`'s default).
const ORDER: SortOptions = SortOptions {
    descending: false,
    nulls_first: false,
};

/// What happened to a record between the reference and the main input.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Flag {
    /// Same key, same compared values.
    Identical,
    /// Same key, some compared value differs.
    Changed,
    /// Key only on the main input.
    New,
    /// Key only on the reference input.
    Deleted,
}

impl Flag {
    /// The text written in the flag field.
    pub(super) fn as_str(self) -> &'static str {
        match self {
            Self::Identical => "identical",
            Self::Changed => "changed",
            Self::New => "new",
            Self::Deleted => "deleted",
        }
    }
}

/// Fields of the diff, bound to the fields of the first records seen.
pub(super) struct Layout {
    /// Fields both sides must have, in order.
    base: SchemaRef,
    /// Outgoing fields: the base ones (nullable), then the flag.
    out: SchemaRef,
    /// Positions of the key fields.
    keys_at: Vec<usize>,
    /// Positions of the compared fields.
    values_at: Vec<usize>,
    /// Encodes keys so bytes sort like the values, the same for both sides.
    keys: RowConverter,
    /// Encodes compared values; `None` when nothing is compared.
    values: Option<RowConverter>,
}

impl Layout {
    /// Binds `config` to `base`, the fields of the first records seen.
    ///
    /// # Errors
    /// A key or value names no field, the flag field clashes, or a key type
    /// can't be compared.
    pub(super) fn new(base: &SchemaRef, config: &MergeDiffConfig) -> Result<Self, Diagnostic> {
        let root = KeyPath::root();
        let keys_at: Vec<usize> = config
            .keys
            .iter()
            .enumerate()
            .map(|(i, k)| find(base, k, root.clone().key("keys").index(i)))
            .collect::<Result<_, _>>()?;
        let values_at: Vec<usize> = match &config.values {
            Some(values) => values
                .iter()
                .enumerate()
                .map(|(i, v)| find(base, v, root.clone().key("values").index(i)))
                .collect::<Result<_, _>>()?,
            None => (0..base.fields().len())
                .filter(|i| !keys_at.contains(i))
                .collect(),
        };
        if base.field_with_name(&config.flag_field).is_ok() {
            return Err(Diagnostic::error(format!(
                "The records already have a field \"{}\". Pick another \"flag_field\".",
                config.flag_field
            ))
            .at_path(root.key("flag_field")));
        }
        let keys = converter(base, &keys_at, ORDER)?;
        let values = if values_at.is_empty() {
            None
        } else {
            Some(converter(base, &values_at, SortOptions::default())?)
        };
        let mut fields: Vec<Field> = base
            .fields()
            .iter()
            .map(|f| f.as_ref().clone().with_nullable(true))
            .collect();
        fields.push(Field::new(&config.flag_field, DataType::Utf8, false));
        let out = Arc::new(Schema::new_with_metadata(fields, base.metadata().clone()));
        Ok(Self {
            base: base.clone(),
            out,
            keys_at,
            values_at,
            keys,
            values,
        })
    }

    /// Outgoing fields.
    pub(super) fn out(&self) -> &SchemaRef {
        &self.out
    }

    /// Empty columns of the base fields, standing in for a side whose
    /// records ran out.
    pub(super) fn empty(&self) -> Vec<ArrayRef> {
        self.base
            .fields()
            .iter()
            .map(|f| new_empty_array(f.data_type()))
            .collect()
    }

    /// Positions in `other` (records of the `side` input) of each base
    /// field, so every batch of both sides lines up with the first one.
    ///
    /// # Errors
    /// `other` lacks a base field, has one more, or a type differs.
    pub(super) fn projection(&self, other: &Schema, side: &str) -> Result<Vec<usize>, Diagnostic> {
        let mut at = Vec::with_capacity(self.base.fields().len());
        for f in self.base.fields() {
            let Ok(i) = other.index_of(f.name()) else {
                return Err(unlike(format!(
                    "The {side} input has no field \"{}\".",
                    f.name()
                )));
            };
            let t = other.field(i).data_type();
            if t != f.data_type() {
                return Err(unlike(format!(
                    "\"{}\" is {t} on the {side} input but {} on the first records.",
                    f.name(),
                    f.data_type()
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
                "The {side} input has a field \"{}\" the first records lack.",
                extra.name()
            )));
        }
        Ok(at)
    }

    /// Keys and compared values of every record of `columns` (base fields,
    /// in order).
    ///
    /// # Errors
    /// Arrow refusing the columns; not expected once the fields are checked.
    pub(super) fn encode(&self, columns: &[ArrayRef]) -> Result<(Rows, Option<Rows>), Diagnostic> {
        let pick =
            |at: &[usize]| -> Vec<ArrayRef> { at.iter().map(|&i| columns[i].clone()).collect() };
        let keys = self
            .keys
            .convert_columns(&pick(&self.keys_at))
            .map_err(failed)?;
        let values = match &self.values {
            Some(c) => Some(c.convert_columns(&pick(&self.values_at)).map_err(failed)?),
            None => None,
        };
        Ok((keys, values))
    }

    /// The outgoing batch of `picks` (`(0, row)` from `main`, `(1, row)` from
    /// `reference`, both base columns), each record flagged by the flag at
    /// the same place.
    ///
    /// # Errors
    /// Arrow refusing the columns; not expected.
    pub(super) fn build(
        &self,
        main: &[ArrayRef],
        reference: &[ArrayRef],
        picks: &[(usize, usize)],
        flags: &[Flag],
    ) -> Result<RecordBatch, Diagnostic> {
        let mut columns: Vec<ArrayRef> = Vec::with_capacity(self.out.fields().len());
        for (m, r) in main.iter().zip(reference) {
            let sides: [&dyn Array; 2] = [m.as_ref(), r.as_ref()];
            columns.push(interleave(&sides, picks).map_err(failed)?);
        }
        let mut flag = StringBuilder::with_capacity(flags.len(), flags.len() * 9);
        for f in flags {
            flag.append_value(f.as_str());
        }
        columns.push(Arc::new(flag.finish()));
        RecordBatch::try_new_with_options(
            self.out.clone(),
            columns,
            &RecordBatchOptions::new().with_row_count(Some(picks.len())),
        )
        .map_err(failed)
    }
}

/// Row encoder for the fields of `base` at `at`, bytes sorting in `order`.
///
/// # Errors
/// A field type the row format can't encode.
fn converter(base: &Schema, at: &[usize], order: SortOptions) -> Result<RowConverter, Diagnostic> {
    let fields = at
        .iter()
        .map(|&i| SortField::new_with_options(base.field(i).data_type().clone(), order))
        .collect();
    RowConverter::new(fields).map_err(|e| {
        Diagnostic::error("The key or compared fields can't be compared.")
            .with_detail(e.to_string())
    })
}

/// The two inputs don't have the same fields.
fn unlike(summary: String) -> Diagnostic {
    Diagnostic::error(summary).with_detail("both inputs need the same field names and types")
}

/// Arrow errors: not expected once the layout is built.
fn failed(e: impl std::fmt::Display) -> Diagnostic {
    Diagnostic::error("The records could not be compared.").with_detail(e.to_string())
}
