//! One input stream of the merge, read batch by batch: the projected columns
//! of the current batch, their encoded sort keys, and the position of the next
//! record to compare. Each batch is checked on arrival: keys must be
//! non-decreasing in the configured sort order.

use arrow_array::{ArrayRef, RecordBatch};
use arrow_row::{Row, Rows};
use arrow_schema::SchemaRef;
use smeltd_core::Diagnostic;

use super::layout::Layout;
use crate::pipeline::Input;

/// One input stream of the merge.
pub(super) struct Stream {
    /// Where the batches come from.
    input: Input,
    /// Upstream label, for error messages.
    name: Box<str>,
    /// A batch already read at startup but not yet taken in.
    pending: Option<RecordBatch>,
    /// True once the input has no more records.
    done: bool,
    /// Projected columns of the current batch (empty arrays once done).
    columns: Vec<ArrayRef>,
    /// Encoded sort keys of the current batch, when non-empty.
    rows: Option<Rows>,
    /// Next record to emit in the current batch.
    pos: usize,
    /// Key of the last record of the previous batch, for the order check.
    last: Vec<u8>,
    /// Whether `last` holds a key yet.
    seen: bool,
    /// Schema of the last batch and where each base field sits in it.
    projection: Option<(SchemaRef, Vec<usize>)>,
}

impl Stream {
    /// Creates a stream for `name` with its first batch `first` already read
    /// (`None` when the stream ended immediately).
    pub(super) fn new(
        name: Box<str>,
        input: Input,
        first: Option<RecordBatch>,
        layout: &Layout,
    ) -> Self {
        Self {
            input,
            name,
            done: first.is_none(),
            pending: first,
            columns: layout.empty(),
            rows: None,
            pos: 0,
            last: Vec::new(),
            seen: false,
            projection: None,
        }
    }

    /// True once the input has no more records to emit.
    pub(super) fn done(&self) -> bool {
        self.done
    }

    /// True when the current batch still has at least one record left.
    pub(super) fn has_current(&self) -> bool {
        self.rows
            .as_ref()
            .is_some_and(|rows| self.pos < rows.num_rows())
    }

    /// Number of records in the current batch (0 when done or empty).
    pub(super) fn len(&self) -> usize {
        self.rows.as_ref().map_or(0, Rows::num_rows)
    }

    /// Projected columns of the current batch.
    pub(super) fn columns(&self) -> &[ArrayRef] {
        &self.columns
    }

    /// Position of the current record in the current batch.
    pub(super) fn pos(&self) -> usize {
        self.pos
    }

    /// Encoded sort key of the current record.
    ///
    /// # Panics
    /// Only called while [`Stream::has_current`] is true (stream is in the heap).
    pub(super) fn key(&self) -> Row<'_> {
        self.rows
            .as_ref()
            .expect("active stream has rows")
            .row(self.pos)
    }

    /// Moves on to the next record of the current batch.
    pub(super) fn advance(&mut self) {
        self.pos += 1;
    }

    /// Reads batches until one holds records, or the stream ends. Callers
    /// must be done with the current batch's records before calling this.
    ///
    /// # Errors
    /// A batch with different fields than the first records, or keys out of
    /// the configured sort order.
    pub(super) async fn fill(&mut self, layout: &Layout) -> Result<(), Diagnostic> {
        loop {
            let next = match self.pending.take() {
                Some(b) => Some(b),
                None if self.done => None,
                None => self.input.recv().await,
            };
            let Some(b) = next else {
                self.done = true;
                self.columns = layout.empty();
                self.rows = None;
                self.pos = 0;
                return Ok(());
            };
            let columns = self.project(&b, layout)?;
            if b.num_rows() == 0 {
                continue;
            }
            let keys = layout.encode(&columns)?;
            self.check(&keys)?;
            self.columns = columns;
            self.rows = Some(keys);
            self.pos = 0;
            return Ok(());
        }
    }

    /// Projected columns of `b`, lined up with the base schema.
    ///
    /// # Errors
    /// `b` has different field names or types.
    fn project(&mut self, b: &RecordBatch, layout: &Layout) -> Result<Vec<ArrayRef>, Diagnostic> {
        let schema = b.schema_ref();
        let at = match &self.projection {
            Some((s, at)) if s == schema => at,
            _ => {
                let at = layout.projection(schema, &self.name)?;
                &self.projection.insert((schema.clone(), at)).1
            }
        };
        Ok(at.iter().map(|&i| b.column(i).clone()).collect())
    }

    /// Checks that keys are non-decreasing within the batch and from the
    /// previous batch, then remembers the last key.
    ///
    /// # Errors
    /// A key coming before the one ahead of it.
    fn check(&mut self, keys: &Rows) -> Result<(), Diagnostic> {
        let n = keys.num_rows();
        if self.seen && keys.row(0).as_ref() < self.last.as_slice() {
            return Err(self.unsorted(1));
        }
        for i in 1..n {
            if keys.row(i).as_ref() < keys.row(i - 1).as_ref() {
                return Err(self.unsorted(i + 1));
            }
        }
        self.last.clear();
        self.last.extend_from_slice(keys.row(n - 1).as_ref());
        self.seen = true;
        Ok(())
    }

    /// Error for record `nth` (1-based) of a batch being out of order.
    fn unsorted(&self, nth: usize) -> Diagnostic {
        Diagnostic::error(format!(
            "The input from \"{}\" is not sorted on its keys (record {nth} of a batch comes before the one ahead of it). Sort it in the same order first.",
            self.name
        ))
    }
}
