//! The run of `unique_rows_sorted`: keeps the first record of every run of
//! equal keys, comparing each record with the one before it.

use std::sync::Arc;

use arrow_array::{ArrayRef, Int64Array, RecordBatch, UInt32Array};
use arrow_select::interleave::interleave_record_batch;
use arrow_select::take::take_record_batch;
use smeltd_core::Diagnostic;

use super::{DUPLICATE, Unique};
use crate::nodes::append::Appender;
use crate::nodes::keys::KeyRows;
use crate::pipeline::{NodeIo, Rejection};

/// Runnable `unique_rows_sorted`.
pub(crate) struct Dedup {
    /// Encodes the key fields.
    keys: KeyRows,
    /// Appends the count field, when configured.
    count: Option<Appender>,
    /// Send duplicates to the error link.
    reject: bool,
    /// Key bytes of the last record seen; `None` before the first or after
    /// the key types changed.
    prev: Option<Vec<u8>>,
    /// Count mode: the last kept record (one row) and how many records it
    /// stands for so far. Held because the next batch may repeat its key.
    held: Option<(RecordBatch, i64)>,
    /// Rows kept from the current batch (reused).
    kept: Vec<u32>,
    /// Count of each kept row (reused).
    counts: Vec<i64>,
    /// Duplicates of the current batch (reused).
    dups: Vec<Rejection>,
}

impl Dedup {
    /// Runner keeping one record per key run.
    pub fn new(keys: KeyRows, count: Option<Appender>, reject: bool) -> Self {
        Self {
            keys,
            count,
            reject,
            prev: None,
            held: None,
            kept: Vec::new(),
            counts: Vec::new(),
            dups: Vec::new(),
        }
    }

    /// Splits `batch` into kept rows (`kept`, `counts`) and duplicates
    /// (`dups`), adding leading duplicates to the held record's count.
    fn split(&mut self, batch: &RecordBatch) -> Result<(), Diagnostic> {
        let (rows, fresh) = self.keys.encode(batch)?;
        if fresh {
            self.prev = None;
        }
        self.kept.clear();
        self.counts.clear();
        self.dups.clear();
        for i in 0..rows.num_rows() {
            let row = rows.row(i);
            let repeat = if i == 0 {
                self.prev.as_deref() == Some(row.data())
            } else {
                rows.row(i - 1) == row
            };
            if repeat {
                match self.counts.last_mut() {
                    Some(c) => *c += 1,
                    None => {
                        if let Some((_, c)) = &mut self.held {
                            *c += 1;
                        }
                    }
                }
                if self.reject {
                    self.dups.push(Rejection::new(
                        i,
                        DUPLICATE,
                        "The record repeats the key of the one before it.",
                    ));
                }
            } else {
                self.kept
                    .push(u32::try_from(i).expect("batch rows fit u32"));
                self.counts.push(1);
            }
        }
        let last = rows.row(rows.num_rows() - 1).data();
        let prev = self.prev.get_or_insert_with(Vec::new);
        prev.clear();
        prev.extend_from_slice(last);
        Ok(())
    }

    /// The kept rows of `batch` without counts. All kept: the batch itself.
    fn plain(&self, batch: &RecordBatch) -> Result<Option<RecordBatch>, Diagnostic> {
        Ok(match self.kept.len() {
            0 => None,
            n if n == batch.num_rows() => Some(batch.clone()),
            _ => {
                let idx = UInt32Array::from_iter_values(self.kept.iter().copied());
                Some(take_record_batch(batch, &idx).map_err(|e| failed(&e))?)
            }
        })
    }

    /// Count mode: the held record (when this batch ends its run) and every
    /// kept row but the last, with counts; the last kept row becomes held.
    fn counted(&mut self, batch: &RecordBatch) -> Result<Vec<RecordBatch>, Diagnostic> {
        let Some(&last) = self.kept.last() else {
            return Ok(Vec::new());
        };
        let mut out = Vec::with_capacity(2);
        let done = self.kept.len() - 1;
        let held = self.held.take();
        let mut indices = Vec::with_capacity(done + 1);
        let mut counts = Vec::with_capacity(done + 1);
        let mut sources: Vec<&RecordBatch> = vec![batch];
        if let Some((h, c)) = &held {
            if h.schema_ref() == batch.schema_ref() || *h.schema() == *batch.schema() {
                sources.push(h);
                indices.push((1, 0));
                counts.push(*c);
            } else {
                out.push(self.with_count(h.clone(), vec![*c])?);
            }
        }
        for (k, c) in self.kept[..done].iter().zip(&self.counts) {
            indices.push((0, *k as usize));
            counts.push(*c);
        }
        if !indices.is_empty() {
            let rows = interleave_record_batch(&sources, &indices).map_err(|e| failed(&e))?;
            out.push(self.with_count(rows, counts)?);
        }
        let c = *self.counts.last().expect("one count per kept row");
        self.held = Some((batch.slice(last as usize, 1), c));
        Ok(out)
    }

    /// `rows` with the count field appended.
    fn with_count(
        &mut self,
        rows: RecordBatch,
        counts: Vec<i64>,
    ) -> Result<RecordBatch, Diagnostic> {
        let column: ArrayRef = Arc::new(Int64Array::from(counts));
        self.count
            .as_mut()
            .expect("count mode")
            .append(&rows, [column])
    }
}

impl Unique for Dedup {
    /// Keeps the first record of each new key, sends duplicates on when
    /// asked, and holds the last kept record in count mode.
    async fn step(&mut self, io: &mut NodeIo, batch: RecordBatch) -> Result<bool, Diagnostic> {
        self.split(&batch)?;
        if !self.dups.is_empty() {
            let dups = std::mem::take(&mut self.dups);
            let listening = io.output.reject(&batch, &dups).await?;
            self.dups = dups;
            if !listening {
                return Ok(false);
            }
        }
        if self.count.is_some() {
            for b in self.counted(&batch)? {
                if !io.output.send(b).await {
                    return Ok(false);
                }
            }
        } else if let Some(b) = self.plain(&batch)?
            && !io.output.send(b).await
        {
            return Ok(false);
        }
        Ok(true)
    }

    /// Sends the held record with its final count.
    async fn finish(&mut self, io: &mut NodeIo) -> Result<(), Diagnostic> {
        if let Some((h, c)) = self.held.take() {
            let b = self.with_count(h, vec![c])?;
            io.output.send(b).await;
        }
        Ok(())
    }
}

/// Arrow failing to pick rows (a bug in the node).
fn failed(e: &arrow_schema::ArrowError) -> Diagnostic {
    Diagnostic::error("The unique records could not be picked.").with_detail(e.to_string())
}
