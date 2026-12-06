//! The k-way merge itself: a zero-allocation min-heap of active stream indices
//! picks the next smallest record across all inputs, flushing outgoing batches
//! of at most `BATCH_ROWS` records and holding only one batch per stream.

use std::cmp::Ordering;

use arrow_array::RecordBatch;
use futures_util::future::join_all;
use smeltd_core::Diagnostic;

use super::layout::Layout;
use super::stream::Stream;
use crate::nodes::sort::SortKey;
use crate::pipeline::{BATCH_ROWS, NodeIo, Output};

/// Records picked for the outgoing batch.
struct Pending {
    /// `(stream_idx, row_idx)` into each stream's current batch.
    picks: Vec<(usize, usize)>,
    /// True once at least one batch has been sent downstream.
    sent: bool,
}

impl Pending {
    /// Sends the picked records, if any, and clears the buffer. Returns
    /// `false` once nobody reads the output.
    ///
    /// # Errors
    /// Arrow refusing the columns; not expected.
    async fn flush(
        &mut self,
        output: &mut Output,
        layout: &Layout,
        streams: &[Stream],
    ) -> Result<bool, Diagnostic> {
        if self.picks.is_empty() {
            return Ok(true);
        }
        let batch = layout.build(streams, &self.picks)?;
        self.picks.clear();
        self.sent = true;
        Ok(output.send(batch).await)
    }
}

/// Merges every stream in `io.streams` in the order given by `keys` and sends
/// the merged records to `io.output`.
///
/// # Errors
/// A key names no field, two inputs have different fields, or an input is not
/// sorted in the configured order.
pub(super) async fn merge(io: NodeIo, keys: &[SortKey]) -> Result<(), Diagnostic> {
    let NodeIo {
        streams: mut inputs,
        mut output,
        ..
    } = io;
    if inputs.is_empty() {
        return Ok(());
    }
    // Read the first batch of every stream concurrently so a single upstream
    // node feeding multiple inputs cannot stall on one full link.
    let firsts: Vec<Option<RecordBatch>> =
        join_all(inputs.iter_mut().map(|(_, input)| input.recv())).await;
    let Some((base, first_name)) = inputs
        .iter()
        .zip(&firsts)
        .find_map(|((name, _), b)| b.as_ref().map(|b| (b.schema(), name.clone())))
    else {
        return Ok(());
    };
    let layout = Layout::new(&base, first_name, keys)?;
    let mut streams: Vec<Stream> = inputs
        .into_iter()
        .zip(firsts)
        .map(|((name, input), first)| Stream::new(name, input, first, &layout))
        .collect();
    // Prime every stream concurrently to its first non-empty batch (or end).
    for res in join_all(streams.iter_mut().map(|s| s.fill(&layout))).await {
        res?;
    }
    let mut heap = build_heap(&streams);
    let mut out = Pending {
        picks: Vec::with_capacity(BATCH_ROWS),
        sent: false,
    };
    while !heap.is_empty() {
        if heap.len() == 1 && out.picks.is_empty() {
            // Only one stream left: pass its remaining records through
            // zero-copy while still validating sort order on each batch.
            let last = heap[0];
            if !drain_last(&mut streams[last], &layout, &mut output, &mut out.sent).await? {
                return Ok(());
            }
            break;
        }
        let winner = heap[0];
        out.picks.push((winner, streams[winner].pos()));
        streams[winner].advance();
        if !streams[winner].has_current() {
            // Flush before refilling because `out.picks` indexes into the
            // current batch of `winner`.
            if !out.flush(&mut output, &layout, &streams).await? {
                return Ok(());
            }
            streams[winner].fill(&layout).await?;
            if streams[winner].done() {
                heap.swap_remove(0);
                if !heap.is_empty() {
                    sift_down(&mut heap, 0, &streams);
                }
            } else {
                sift_down(&mut heap, 0, &streams);
            }
        } else {
            sift_down(&mut heap, 0, &streams);
            if out.picks.len() == BATCH_ROWS && !out.flush(&mut output, &layout, &streams).await? {
                return Ok(());
            }
        }
    }
    if !out.flush(&mut output, &layout, &streams).await? {
        return Ok(());
    }
    if !out.sent {
        // Schema was seen on empty batches, so still announce the fields.
        output
            .send(RecordBatch::new_empty(layout.out().clone()))
            .await;
    }
    Ok(())
}

/// Emits the rest of the single remaining stream in zero-copy slices of at
/// most `BATCH_ROWS` records, checking schema and sort order on every batch.
/// Returns `false` once nobody reads the output.
///
/// # Errors
/// Schema mismatch or out-of-order keys in a later batch of `stream`.
async fn drain_last(
    stream: &mut Stream,
    layout: &Layout,
    output: &mut Output,
    sent: &mut bool,
) -> Result<bool, Diagnostic> {
    while !stream.done() {
        let mut offset = stream.pos();
        let total = stream.len();
        while offset < total {
            let chunk = (total - offset).min(BATCH_ROWS);
            let batch = layout.slice(stream.columns(), offset, chunk)?;
            *sent = true;
            if !output.send(batch).await {
                return Ok(false);
            }
            offset += chunk;
        }
        stream.fill(layout).await?;
    }
    Ok(true)
}

/// Builds a min-heap containing the index of every active (non-done) stream.
fn build_heap(streams: &[Stream]) -> Vec<usize> {
    let mut heap: Vec<usize> = (0..streams.len()).filter(|&i| !streams[i].done()).collect();
    for i in (0..heap.len() / 2).rev() {
        sift_down(&mut heap, i, streams);
    }
    heap
}

/// Restores the min-heap invariant starting at `idx`.
fn sift_down(heap: &mut [usize], mut idx: usize, streams: &[Stream]) {
    let len = heap.len();
    loop {
        let left = idx * 2 + 1;
        if left >= len {
            break;
        }
        let right = left + 1;
        let smallest = if right < len && less(heap[right], heap[left], streams) {
            right
        } else {
            left
        };
        if less(heap[smallest], heap[idx], streams) {
            heap.swap(idx, smallest);
            idx = smallest;
        } else {
            break;
        }
    }
}

/// True when stream `a`'s current record comes before stream `b`'s; equal keys
/// break ties by stream index (link order) so the merge is deterministic.
fn less(a: usize, b: usize, streams: &[Stream]) -> bool {
    match streams[a].key().cmp(&streams[b].key()) {
        Ordering::Less => true,
        Ordering::Greater => false,
        Ordering::Equal => a < b,
    }
}
