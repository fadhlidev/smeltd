//! The split of `split_field_to_records` bound to one set of incoming
//! fields, and the separator it splits on.

use std::sync::Arc;

use arrow_array::builder::{Int64Builder, StringBuilder};
use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef, RecordBatch, RecordBatchOptions, UInt32Array};
use arrow_cast::cast;
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use arrow_select::take::take;
use regex::Regex;
use smeltd_core::{Diagnostic, KeyPath, ValueType};

use super::SplitToRecordsConfig;
use crate::nodes::keys::find;
use crate::pipeline::BATCH_ROWS;
use crate::types;

/// What the text is split on.
pub(super) enum Splitter {
    /// Plain text.
    Text(String),
    /// Regular expression that never matches empty text.
    Pattern(Regex),
}

impl Splitter {
    /// Every part of `text`, in order.
    fn parts<'a>(&'a self, text: &'a str) -> Box<dyn Iterator<Item = &'a str> + 'a> {
        match self {
            Splitter::Text(sep) => Box::new(text.split(sep.as_str())),
            Splitter::Pattern(re) => Box::new(re.split(text)),
        }
    }
}

/// Where the part goes in the outgoing records.
enum PartAt {
    /// Replaces the incoming column at this position.
    Replace(usize),
    /// Added after the incoming columns.
    Append,
}

/// The split planned against one set of incoming fields.
pub(super) struct Plan {
    /// Position of the split field among the incoming ones.
    source: usize,
    /// Where the part goes.
    part_at: PartAt,
    /// True: an index field follows the part.
    indexed: bool,
    /// Outgoing fields.
    schema: SchemaRef,
}

impl Plan {
    /// Binds `c` to the incoming fields `input`.
    ///
    /// # Errors
    /// A missing or non-text field, or `target` / `index_field` named like
    /// a field the records keep.
    pub(super) fn new(c: &SplitToRecordsConfig, input: &SchemaRef) -> Result<Self, Diagnostic> {
        let root = KeyPath::root();
        let source = find(input, &c.field, root.clone().key("field"))?;
        if types::value_type(input.field(source)) != Some(ValueType::String) {
            return Err(Diagnostic::error(format!(
                "\"{}\" is not text, so it can't be split.",
                c.field
            ))
            .with_detail("turn it into text first with select_values")
            .at_path(root.key("field")));
        }
        let mut fields: Vec<Field> = input.fields().iter().map(|f| f.as_ref().clone()).collect();
        let part_at = match &c.target {
            None => {
                fields[source] = Field::new(&c.field, DataType::Utf8, true);
                PartAt::Replace(source)
            }
            Some(target) => {
                if input.fields().iter().any(|f| f.name() == target) {
                    return Err(taken(target).at_path(root.key("target")));
                }
                fields.push(Field::new(target, DataType::Utf8, true));
                PartAt::Append
            }
        };
        if let Some(index) = &c.index_field {
            if fields.iter().any(|f| f.name() == index) {
                return Err(taken(index).at_path(root.key("index_field")));
            }
            fields.push(Field::new(index, DataType::Int64, true));
        }
        Ok(Self {
            source,
            part_at,
            indexed: c.index_field.is_some(),
            schema: Arc::new(Schema::new(fields)),
        })
    }

    /// One record per part of each record of `batch`, in order, sent as
    /// batches of at most [`BATCH_ROWS`] records. An empty `batch` gives one
    /// empty batch, so the outgoing fields still pass downstream.
    ///
    /// # Errors
    /// Arrow refusing the text cast or the output columns; not expected
    /// once the plan is built.
    pub(super) fn apply(
        &self,
        batch: &RecordBatch,
        splitter: &Splitter,
        skip_empty: bool,
    ) -> Result<Vec<RecordBatch>, Diagnostic> {
        let column = batch.column(self.source);
        let text = if column.data_type() == &DataType::Utf8 {
            column.clone()
        } else {
            cast(column, &DataType::Utf8).map_err(failed)?
        };
        let text = text.as_string::<i32>();
        let mut chunk = Chunk::default();
        let mut out = Vec::new();
        for row in 0..batch.num_rows() {
            // A batch holds at most a few thousand records, well within u32.
            let at = u32::try_from(row).unwrap_or(u32::MAX);
            let mut n = 0_i64;
            if text.is_valid(row) {
                for p in splitter.parts(text.value(row)) {
                    if skip_empty && p.is_empty() {
                        continue;
                    }
                    n += 1;
                    chunk.push(at, Some(p), Some(n));
                    if chunk.rows.len() >= BATCH_ROWS {
                        out.push(self.flush(batch, &mut chunk)?);
                    }
                }
            }
            if n == 0 {
                chunk.push(at, None, None);
                if chunk.rows.len() >= BATCH_ROWS {
                    out.push(self.flush(batch, &mut chunk)?);
                }
            }
        }
        if !chunk.rows.is_empty() || out.is_empty() {
            out.push(self.flush(batch, &mut chunk)?);
        }
        Ok(out)
    }

    /// Builds the outgoing batch from `chunk` and empties it.
    ///
    /// # Errors
    /// Arrow refusing the columns; not expected.
    fn flush(&self, batch: &RecordBatch, chunk: &mut Chunk) -> Result<RecordBatch, Diagnostic> {
        let rows = UInt32Array::from(std::mem::take(&mut chunk.rows));
        let n = rows.len();
        let parts: ArrayRef = Arc::new(chunk.parts.finish());
        let mut columns: Vec<ArrayRef> = Vec::with_capacity(self.schema.fields().len());
        for (i, column) in batch.columns().iter().enumerate() {
            match self.part_at {
                PartAt::Replace(at) if at == i => columns.push(parts.clone()),
                _ => columns.push(take(column, &rows, None).map_err(failed)?),
            }
        }
        if matches!(self.part_at, PartAt::Append) {
            columns.push(parts);
        }
        if self.indexed {
            columns.push(Arc::new(chunk.index.finish()));
        } else {
            chunk.index = Int64Builder::new();
        }
        RecordBatch::try_new_with_options(
            self.schema.clone(),
            columns,
            &RecordBatchOptions::new().with_row_count(Some(n)),
        )
        .map_err(failed)
    }
}

/// Outgoing records gathered for the next batch.
#[derive(Default)]
struct Chunk {
    /// Incoming row each record copies its other fields from.
    rows: Vec<u32>,
    /// The parts.
    parts: StringBuilder,
    /// Position of each part, from 1.
    index: Int64Builder,
}

impl Chunk {
    /// Adds one record: copied from incoming `row`, holding `part` at
    /// position `index`.
    fn push(&mut self, row: u32, part: Option<&str>, index: Option<i64>) {
        self.rows.push(row);
        self.parts.append_option(part);
        self.index.append_option(index);
    }
}

/// A new field named like a field the records keep.
fn taken(name: &str) -> Diagnostic {
    Diagnostic::error(format!(
        "The records already have a field \"{name}\". Pick another name."
    ))
}

/// Arrow errors: not expected once the plan is built.
fn failed(e: impl std::fmt::Display) -> Diagnostic {
    Diagnostic::error("The field could not be split into records.").with_detail(e.to_string())
}
