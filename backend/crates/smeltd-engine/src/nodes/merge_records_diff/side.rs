//! One input of the diff, read batch by batch: the records of the current
//! batch with their encoded keys and compared values, and the position of
//! the next record to compare. Each batch is checked on arrival: keys must
//! go strictly up, so the input is sorted and no key repeats.

use arrow_array::{ArrayRef, RecordBatch};
use arrow_row::{Row, Rows};
use arrow_schema::SchemaRef;
use smeltd_core::Diagnostic;

use super::layout::Layout;
use crate::pipeline::Input;

/// One input of the diff.
pub(super) struct Side {
    /// Where the batches come from.
    input: Input,
    /// Input name, for messages.
    name: &'static str,
    /// A batch already read but not yet taken in (the first one).
    pending: Option<RecordBatch>,
    /// True once the input has no more records.
    done: bool,
    /// Base columns of the current batch (empty once done).
    columns: Vec<ArrayRef>,
    /// Encoded keys and compared values of the current batch, if it has
    /// records.
    rows: Option<(Rows, Option<Rows>)>,
    /// Next record to compare in the current batch.
    pos: usize,
    /// Key of the last record of the previous batch, for the order check.
    last: Vec<u8>,
    /// Whether `last` holds a key yet.
    seen: bool,
    /// Fields of the last batch and where each base field sits in them.
    projection: Option<(SchemaRef, Vec<usize>)>,
}

impl Side {
    /// The `name` input, its first batch `first` already read (`None` when
    /// the input sent nothing at all).
    pub(super) fn new(
        input: Input,
        name: &'static str,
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

    /// True when a record is waiting to be compared, or the input is done;
    /// false when the next batch must be read first.
    pub(super) fn ready(&self) -> bool {
        self.done || self.key().is_some()
    }

    /// Base columns of the current batch.
    pub(super) fn columns(&self) -> &[ArrayRef] {
        &self.columns
    }

    /// Position of the current record in the current batch.
    pub(super) fn pos(&self) -> usize {
        self.pos
    }

    /// Key of the current record, `None` when there is none.
    pub(super) fn key(&self) -> Option<Row<'_>> {
        let (keys, _) = self.rows.as_ref()?;
        (self.pos < keys.num_rows()).then(|| keys.row(self.pos))
    }

    /// Compared values of the current record, `None` when nothing is
    /// compared or there is no current record.
    pub(super) fn values(&self) -> Option<Row<'_>> {
        let (keys, values) = self.rows.as_ref()?;
        (self.pos < keys.num_rows()).then(|| values.as_ref().map(|v| v.row(self.pos)))?
    }

    /// Moves on to the next record of the current batch.
    pub(super) fn advance(&mut self) {
        self.pos += 1;
    }

    /// Reads batches until one holds records, or the input ends. Callers
    /// must be done with the current batch's records, which are dropped.
    ///
    /// # Errors
    /// A batch with other fields than the first records, keys out of order
    /// or a key seen twice.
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
            let (keys, values) = layout.encode(&columns)?;
            self.check(&keys)?;
            self.columns = columns;
            self.rows = Some((keys, values));
            self.pos = 0;
            return Ok(());
        }
    }

    /// Base columns of `b`, lined up with the first records.
    ///
    /// # Errors
    /// `b` has other field names or types.
    fn project(&mut self, b: &RecordBatch, layout: &Layout) -> Result<Vec<ArrayRef>, Diagnostic> {
        let schema = b.schema_ref();
        let at = match &self.projection {
            Some((s, at)) if s == schema => at,
            _ => {
                let at = layout.projection(schema, self.name)?;
                &self.projection.insert((schema.clone(), at)).1
            }
        };
        Ok(at.iter().map(|&i| b.column(i).clone()).collect())
    }

    /// Checks the keys go strictly up within the batch and from the
    /// previous one, then remembers the last key.
    ///
    /// # Errors
    /// A key smaller than the one before it, or the same.
    fn check(&mut self, keys: &Rows) -> Result<(), Diagnostic> {
        let n = keys.num_rows();
        if self.seen {
            self.order(keys.row(0).as_ref(), &self.last, 1)?;
        }
        for i in 1..n {
            self.order(keys.row(i).as_ref(), keys.row(i - 1).as_ref(), i + 1)?;
        }
        self.last.clear();
        self.last.extend_from_slice(keys.row(n - 1).as_ref());
        self.seen = true;
        Ok(())
    }

    /// Checks key `now` (record `nth`, 1-based, of a batch) comes after
    /// `before`.
    ///
    /// # Errors
    /// `now` is the same key, or a smaller one.
    fn order(&self, now: &[u8], before: &[u8], nth: usize) -> Result<(), Diagnostic> {
        match now.cmp(before) {
            std::cmp::Ordering::Greater => Ok(()),
            std::cmp::Ordering::Equal => Err(Diagnostic::error(format!(
                "The {} input has the same key twice (record {nth} of a batch). Each key may appear only once per input.",
                self.name
            ))),
            std::cmp::Ordering::Less => Err(Diagnostic::error(format!(
                "The {} input is not sorted on its keys (record {nth} of a batch comes before the one ahead of it). Sort it ascending with nulls last first.",
                self.name
            ))),
        }
    }
}
