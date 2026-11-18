//! The run of `unique_rows_hash`: remembers every key seen and keeps a
//! record only the first time its key shows up, in any order.

use arrow_array::{BooleanArray, RecordBatch};
use arrow_select::filter::filter_record_batch;
use hashbrown::{DefaultHashBuilder, HashTable};
use smeltd_core::Diagnostic;
use std::hash::BuildHasher;

use super::{DUPLICATE, Unique};
use crate::nodes::keys::KeyRows;
use crate::pipeline::{NodeIo, Rejection};

/// Runnable `unique_rows_hash`.
pub(crate) struct Seen {
    /// Encodes the key fields.
    keys: KeyRows,
    /// Send duplicates to the error link.
    reject: bool,
    /// Bytes of every key seen, back to back: one allocation that grows,
    /// instead of one per key.
    arena: Vec<u8>,
    /// Keys seen, as `start..end` ranges of `arena`.
    table: HashTable<(usize, usize)>,
    /// Hashes key bytes.
    hasher: DefaultHashBuilder,
    /// Which rows of the current batch are new (reused).
    keep: Vec<bool>,
    /// Duplicates of the current batch (reused).
    dups: Vec<Rejection>,
}

impl Seen {
    /// Runner remembering keys in memory.
    pub fn new(keys: KeyRows, reject: bool) -> Self {
        Self {
            keys,
            reject,
            arena: Vec::new(),
            table: HashTable::new(),
            hasher: DefaultHashBuilder::default(),
            keep: Vec::new(),
            dups: Vec::new(),
        }
    }

    /// Marks each row of `batch` new or duplicate, remembering new keys.
    /// Returns how many are new.
    fn mark(&mut self, batch: &RecordBatch) -> Result<usize, Diagnostic> {
        let (rows, fresh) = self.keys.encode(batch)?;
        if fresh {
            // Keys of other types encode differently: they can't match.
            self.table.clear();
            self.arena.clear();
        }
        self.keep.clear();
        self.dups.clear();
        let mut new = 0;
        for i in 0..rows.num_rows() {
            let key = rows.row(i).data();
            let hash = self.hasher.hash_one(key);
            let arena = &self.arena;
            if self
                .table
                .find(hash, |&(s, e)| &arena[s..e] == key)
                .is_some()
            {
                self.keep.push(false);
                if self.reject {
                    self.dups.push(Rejection::new(
                        i,
                        DUPLICATE,
                        "The record repeats the key of an earlier one.",
                    ));
                }
            } else {
                let start = self.arena.len();
                self.arena.extend_from_slice(key);
                let (arena, hasher) = (&self.arena, &self.hasher);
                self.table
                    .insert_unique(hash, (start, arena.len()), |&(s, e)| {
                        hasher.hash_one(&arena[s..e])
                    });
                self.keep.push(true);
                new += 1;
            }
        }
        Ok(new)
    }
}

impl Unique for Seen {
    /// Sends the records with new keys, and the duplicates on when asked.
    async fn step(&mut self, io: &mut NodeIo, batch: RecordBatch) -> Result<bool, Diagnostic> {
        let new = self.mark(&batch)?;
        if !self.dups.is_empty() {
            let dups = std::mem::take(&mut self.dups);
            let listening = io.output.reject(&batch, &dups).await?;
            self.dups = dups;
            if !listening {
                return Ok(false);
            }
        }
        let out = match new {
            0 => return Ok(true),
            n if n == batch.num_rows() => batch,
            _ => {
                // The mask is built anyway; handing over the Vec avoids a copy.
                let mask = BooleanArray::from(std::mem::take(&mut self.keep));
                filter_record_batch(&batch, &mask).map_err(|e| {
                    Diagnostic::error("The unique records could not be picked.")
                        .with_detail(e.to_string())
                })?
            }
        };
        Ok(io.output.send(out).await)
    }

    /// Nothing is held.
    async fn finish(&mut self, _: &mut NodeIo) -> Result<(), Diagnostic> {
        Ok(())
    }
}
