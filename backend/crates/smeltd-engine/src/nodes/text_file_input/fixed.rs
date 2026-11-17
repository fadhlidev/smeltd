//! Cutting fixed-width text into records.

use std::sync::Arc;

use arrow_array::builder::StringBuilder;
use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::SchemaRef;
use smeltd_core::Diagnostic;

use crate::nodes::file_read::arrow_problem;
use crate::pipeline::BATCH_ROWS;

/// Incremental fixed-width parser for one file: takes text in pieces of
/// any size, gives batches of all-text records.
pub(super) struct FixedCutter {
    /// Width of each field, in characters.
    widths: Vec<usize>,
    /// Layout of the batches made (every field text).
    schema: SchemaRef,
    /// One column builder per field, reused across batches.
    columns: Vec<StringBuilder>,
    /// Records in the builders.
    rows: usize,
    /// Start of a line not ended yet.
    partial: String,
    /// Whether the next line is a header to skip.
    skip_header: bool,
}

impl FixedCutter {
    /// Parser for records of `widths`, building batches of `schema`.
    pub(super) fn new(widths: Vec<usize>, schema: SchemaRef, header: bool) -> Self {
        let columns = widths
            .iter()
            .map(|w| StringBuilder::with_capacity(BATCH_ROWS, BATCH_ROWS * w))
            .collect();
        Self {
            widths,
            schema,
            columns,
            rows: 0,
            partial: String::new(),
            skip_header: header,
        }
    }

    /// Cuts the complete lines of `text` (joined to what was left over)
    /// into records, appending each full batch to `out`.
    ///
    /// # Errors
    /// Arrow refusing a batch (a bug).
    pub(super) fn feed(
        &mut self,
        text: &str,
        out: &mut Vec<RecordBatch>,
    ) -> Result<(), Diagnostic> {
        let mut rest = text;
        while let Some(end) = rest.find('\n') {
            let piece = &rest[..end];
            rest = &rest[end + 1..];
            if self.partial.is_empty() {
                self.line(piece, out)?;
            } else {
                let mut line = std::mem::take(&mut self.partial);
                line.push_str(piece);
                self.line(&line, out)?;
                // Keep the grown buffer for the next split line.
                line.clear();
                self.partial = line;
            }
        }
        self.partial.push_str(rest);
        Ok(())
    }

    /// Ends the text: a last line without line break becomes a record, and
    /// the records not sent yet make a final batch.
    ///
    /// # Errors
    /// Arrow refusing a batch (a bug).
    pub(super) fn finish(&mut self, out: &mut Vec<RecordBatch>) -> Result<(), Diagnostic> {
        if !self.partial.is_empty() {
            let line = std::mem::take(&mut self.partial);
            self.line(&line, out)?;
        }
        if self.rows > 0 {
            out.push(self.batch()?);
        }
        Ok(())
    }

    /// Adds one line (without its line break) as a record, unless it is
    /// the header or blank.
    fn line(&mut self, line: &str, out: &mut Vec<RecordBatch>) -> Result<(), Diagnostic> {
        let line = line.strip_suffix('\r').unwrap_or(line);
        if std::mem::take(&mut self.skip_header) || line.trim().is_empty() {
            return Ok(());
        }
        let mut chars = line.char_indices();
        let mut start = 0;
        for (column, &width) in self.columns.iter_mut().zip(&self.widths) {
            // Byte position after `width` more characters, or the line end.
            let end = chars
                .nth(width - 1)
                .map_or(line.len(), |(i, c)| i + c.len_utf8());
            let value = line.get(start..end).unwrap_or_default().trim();
            if value.is_empty() {
                column.append_null();
            } else {
                column.append_value(value);
            }
            start = end;
        }
        self.rows += 1;
        if self.rows == BATCH_ROWS {
            out.push(self.batch()?);
        }
        Ok(())
    }

    /// The records built so far as a batch; the builders start over.
    fn batch(&mut self) -> Result<RecordBatch, Diagnostic> {
        self.rows = 0;
        let columns: Vec<ArrayRef> = self
            .columns
            .iter_mut()
            .map(|c| Arc::new(c.finish()) as ArrayRef)
            .collect();
        RecordBatch::try_new(self.schema.clone(), columns).map_err(arrow_problem)
    }
}
