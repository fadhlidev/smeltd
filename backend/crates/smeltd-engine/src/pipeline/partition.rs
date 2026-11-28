//! Hash partitioning between the copies of a node (`partition_by`): records
//! with the same values in the listed fields always reach the same copy, in
//! the order they arrived.
//!
//! A partitioned node gets one input queue per copy instead of one shared
//! queue. A router task reads the node's shared queue, hashes the key fields
//! of each batch and hands every copy the records that hash to it. The
//! router counts as part of the node, so when a key field is missing the
//! node fails with that problem.

use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch, UInt32Array};
use arrow_select::take::take_record_batch;
use async_channel::{Receiver, Sender};
use datafusion::common::hash_utils::{RandomState, create_hashes};
use smeltd_core::Diagnostic;

/// Fixed hash seed, so the same key reaches the same copy in every run.
const SEED: RandomState = RandomState::with_seed(0);

/// Splits a node's input between its copies by the hash of key fields.
pub(crate) struct Partitioner {
    /// Key fields, in the order they are hashed.
    fields: Arc<[Box<str>]>,
    /// The node's shared input queue.
    rx: Receiver<RecordBatch>,
    /// One queue per copy, in copy order.
    txs: Vec<Sender<RecordBatch>>,
}

impl Partitioner {
    /// Router from `rx` into `txs` (one per copy), keyed on `fields`.
    pub(crate) fn new(
        fields: &[String],
        rx: Receiver<RecordBatch>,
        txs: Vec<Sender<RecordBatch>>,
    ) -> Self {
        Self {
            fields: fields.iter().map(|f| f.as_str().into()).collect(),
            rx,
            txs,
        }
    }

    /// Routes every batch until the input ends or no copy reads any more.
    ///
    /// # Errors
    /// When a batch lacks a key field, or its values can't be hashed.
    pub(crate) async fn run(self) -> Result<(), Diagnostic> {
        let mut open = vec![true; self.txs.len()];
        // Reused per batch: hash per record and record numbers per copy.
        let mut hashes = Vec::new();
        let mut picks: Vec<Vec<u32>> = vec![Vec::new(); self.txs.len()];
        while let Ok(batch) = self.rx.recv().await {
            let parts = self.split(&batch, &mut hashes, &mut picks)?;
            for (copy, part) in parts {
                if open[copy] {
                    open[copy] = self.txs[copy].send(part).await.is_ok();
                }
            }
            if !open.contains(&true) {
                break;
            }
        }
        Ok(())
    }

    /// The parts of `batch` per copy that gets records, as `(copy, records)`.
    /// A batch whose records all go to one copy is passed on whole.
    fn split(
        &self,
        batch: &RecordBatch,
        hashes: &mut Vec<u64>,
        picks: &mut [Vec<u32>],
    ) -> Result<Vec<(usize, RecordBatch)>, Diagnostic> {
        let rows = batch.num_rows();
        if rows == 0 {
            return Ok(Vec::new());
        }
        let keys = self.keys(batch)?;
        hashes.clear();
        hashes.resize(rows, 0);
        create_hashes(&keys, &SEED, hashes).map_err(|e| {
            Diagnostic::error("The records could not be split between the copies.")
                .with_detail(e.to_string())
        })?;
        let copies = picks.len() as u64;
        for p in picks.iter_mut() {
            p.clear();
        }
        for (row, h) in hashes.iter().enumerate() {
            // Both fit: copies is a u32 and a batch holds at most u32::MAX rows.
            #[allow(clippy::cast_possible_truncation)]
            picks[(h % copies) as usize].push(row as u32);
        }
        let mut parts = Vec::new();
        for (copy, rows_of) in picks.iter().enumerate() {
            if rows_of.len() == rows {
                return Ok(vec![(copy, batch.clone())]);
            }
            if !rows_of.is_empty() {
                let idx = UInt32Array::from(rows_of.clone());
                let part = take_record_batch(batch, &idx).map_err(|e| {
                    Diagnostic::error("The records could not be split between the copies.")
                        .with_detail(e.to_string())
                })?;
                parts.push((copy, part));
            }
        }
        Ok(parts)
    }

    /// The key columns of `batch`, in [`Partitioner::fields`] order.
    fn keys(&self, batch: &RecordBatch) -> Result<Vec<ArrayRef>, Diagnostic> {
        self.fields
            .iter()
            .map(|f| {
                batch.column_by_name(f).cloned().ok_or_else(|| {
                    let have: Vec<_> = batch
                        .schema()
                        .fields()
                        .iter()
                        .map(|f| f.name().clone())
                        .collect();
                    Diagnostic::error(format!(
                        "The records have no field \"{f}\" to split the copies by. Fix \"partition_by\"."
                    ))
                    .with_detail(format!("fields: {}", have.join(", ")))
                })
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{Array, Int64Array, StringArray};

    use super::*;

    /// Batch with an `id` column 0.. and a `k` text column.
    fn batch(keys: &[Option<&str>]) -> RecordBatch {
        let n = i64::try_from(keys.len()).expect("fits");
        let id: ArrayRef = Arc::new(Int64Array::from_iter_values(0..n));
        let k: ArrayRef = Arc::new(StringArray::from(keys.to_vec()));
        RecordBatch::try_from_iter([("id", id), ("k", k)]).expect("batch")
    }

    /// `(id, k)` of every record in `batches`.
    fn rows(batches: &[RecordBatch]) -> Vec<(i64, Option<String>)> {
        let mut out = Vec::new();
        for b in batches {
            let id = b
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("id");
            let k = b
                .column(1)
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("k");
            for i in 0..b.num_rows() {
                out.push((id.value(i), k.is_valid(i).then(|| k.value(i).to_owned())));
            }
        }
        out
    }

    /// Runs a partitioner over `input` into `copies` queues and returns what
    /// each copy got.
    async fn route(
        fields: &[&str],
        copies: usize,
        input: Vec<RecordBatch>,
    ) -> Result<Vec<Vec<RecordBatch>>, Diagnostic> {
        let (tx, rx) = async_channel::unbounded();
        for b in input {
            tx.send(b).await.expect("send");
        }
        drop(tx);
        let (txs, rxs): (Vec<_>, Vec<_>) = (0..copies).map(|_| async_channel::unbounded()).unzip();
        let fields: Vec<String> = fields.iter().map(|f| (*f).to_owned()).collect();
        Partitioner::new(&fields, rx, txs).run().await?;
        Ok(rxs
            .into_iter()
            .map(|r| std::iter::from_fn(|| r.try_recv().ok()).collect())
            .collect())
    }

    /// Every record reaches exactly one copy, each key one copy only, and
    /// the records of a copy keep their arrival order.
    #[tokio::test]
    async fn same_key_same_copy_in_order() {
        let keys: Vec<Option<&str>> = (0..200)
            .map(|i| match i % 5 {
                0 => None,
                1 => Some("a"),
                2 => Some("é"),
                3 => Some(""),
                _ => Some("b"),
            })
            .collect();
        let got = route(&["k"], 3, vec![batch(&keys[..120]), batch(&keys[120..])])
            .await
            .expect("routed");
        let mut all = 0;
        let mut owner = std::collections::HashMap::new();
        for (copy, batches) in got.iter().enumerate() {
            let rs = rows(batches);
            all += rs.len();
            for (_, k) in &rs {
                assert_eq!(*owner.entry(k.clone()).or_insert(copy), copy, "key {k:?}");
            }
            // Ids restart per input batch; within each part they rise.
            for b in batches {
                let ids: Vec<i64> = rows(std::slice::from_ref(b))
                    .into_iter()
                    .map(|r| r.0)
                    .collect();
                assert!(ids.is_sorted(), "{ids:?}");
            }
        }
        assert_eq!(all, 200);
        assert!(
            owner
                .values()
                .collect::<std::collections::HashSet<_>>()
                .len()
                > 1
        );
    }

    /// The same key goes to the same copy in every run.
    #[tokio::test]
    async fn is_deterministic() {
        let keys = [Some("x"), Some("y"), Some("z"), None];
        let a = route(&["k", "id"], 4, vec![batch(&keys)]).await.expect("a");
        let b = route(&["k", "id"], 4, vec![batch(&keys)]).await.expect("b");
        let shape = |g: &[Vec<RecordBatch>]| g.iter().map(|b| rows(b)).collect::<Vec<_>>();
        assert_eq!(shape(&a), shape(&b));
    }

    /// One copy gets the batch whole; empty batches go nowhere.
    #[tokio::test]
    async fn whole_and_empty_batches() {
        let got = route(&["k"], 1, vec![batch(&[Some("a"), Some("b")]), batch(&[])])
            .await
            .expect("routed");
        assert_eq!(got[0].len(), 1);
        assert_eq!(got[0][0].num_rows(), 2);
    }

    /// A missing key field fails, naming the field and listing what is there.
    #[tokio::test]
    async fn missing_field_fails() {
        let err = route(&["nope"], 2, vec![batch(&[Some("a")])])
            .await
            .expect_err("missing");
        assert_eq!(
            err.summary,
            "The records have no field \"nope\" to split the copies by. Fix \"partition_by\"."
        );
        assert_eq!(err.detail.as_deref(), Some("fields: id, k"));
    }

    /// The router stops once no copy reads, and skips copies that stopped.
    #[tokio::test]
    async fn stops_when_copies_stop() {
        let (tx, rx) = async_channel::unbounded();
        for _ in 0..3 {
            tx.send(batch(&[Some("a"), Some("b"), Some("c"), Some("d")]))
                .await
                .expect("send");
        }
        let (a, ra) = async_channel::unbounded();
        let (b, rb) = async_channel::unbounded();
        drop(ra);
        drop(rb);
        Partitioner::new(&["k".to_owned()], rx, vec![a, b])
            .run()
            .await
            .expect("ends");
        // It returned without draining the input.
        assert!(!tx.is_empty());
    }
}
