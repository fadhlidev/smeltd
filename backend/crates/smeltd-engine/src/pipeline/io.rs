//! Node inputs and outputs: the ends of the bounded channels that links become
//! at run time, plus the record counters shown in the run report.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use arrow_array::RecordBatch;
use tokio::sync::mpsc;

/// Records that went in and out of one node. Updated by [`Input`] and
/// [`Output`], read by the executor once the node is done.
#[derive(Debug, Default)]
pub struct Stats {
    /// Records received from every input link.
    records_in: AtomicU64,
    /// Records sent, counted once per batch however many links receive it.
    records_out: AtomicU64,
}

impl Stats {
    /// Records received so far.
    pub fn records_in(&self) -> u64 {
        self.records_in.load(Ordering::Relaxed)
    }

    /// Records sent so far.
    pub fn records_out(&self) -> u64 {
        self.records_out.load(Ordering::Relaxed)
    }

    /// Adds `n` to a counter. Relaxed is enough: totals are read after the
    /// node's task has finished, which already synchronises.
    fn add(counter: &AtomicU64, n: usize) {
        counter.fetch_add(n as u64, Ordering::Relaxed);
    }
}

/// Everything a running node talks to.
pub struct NodeIo {
    /// The node's id, for log lines and messages.
    pub step: Arc<str>,
    /// Batches from every main link into the node, merged in arrival order.
    pub input: Input,
    /// Main links out of the node.
    pub output: Output,
}

/// Receiving end shared by every link into a node.
pub struct Input {
    /// `None` when nothing links into the node (a source).
    rx: Option<mpsc::Receiver<RecordBatch>>,
    /// Counter for `records_in`.
    stats: Arc<Stats>,
}

impl Input {
    /// Builds an input. `rx` is `None` for nodes without incoming links.
    pub(crate) fn new(rx: Option<mpsc::Receiver<RecordBatch>>, stats: Arc<Stats>) -> Self {
        Self { rx, stats }
    }

    /// Next batch, or `None` once every upstream node is done (right away for
    /// a node without inputs).
    pub async fn recv(&mut self) -> Option<RecordBatch> {
        let batch = self.rx.as_mut()?.recv().await?;
        Stats::add(&self.stats.records_in, batch.num_rows());
        Some(batch)
    }
}

/// One outgoing link.
struct OutLink {
    /// Port the link leaves from, `None` for the node's single output.
    port: Option<Box<str>>,
    /// Channel into the target node.
    tx: mpsc::Sender<RecordBatch>,
    /// False once the target stopped reading.
    open: bool,
}

/// Sending side of a node. Every link on a port gets every batch: batches are
/// reference counted, so the copy is cheap.
pub struct Output {
    /// Outgoing main links.
    links: Vec<OutLink>,
    /// Counter for `records_out`.
    stats: Arc<Stats>,
}

impl Output {
    /// Builds an output with no links.
    pub(crate) fn new(stats: Arc<Stats>) -> Self {
        Self {
            links: Vec::new(),
            stats,
        }
    }

    /// Adds a link leaving from `port` (`None` = the single output).
    pub(crate) fn connect(&mut self, port: Option<&str>, tx: mpsc::Sender<RecordBatch>) {
        self.links.push(OutLink {
            port: port.map(Into::into),
            tx,
            open: true,
        });
    }

    /// Sends `batch` to every link of the single output, waiting while a
    /// target's buffer is full. Returns `false` when links exist but none is
    /// listening any more, so the node can stop producing. A node without
    /// outgoing links (an end node) always gets `true`.
    pub async fn send(&mut self, batch: RecordBatch) -> bool {
        self.send_on(None, batch).await
    }

    /// Like [`Output::send`], for the links leaving from the named `port`.
    pub async fn send_to(&mut self, port: &str, batch: RecordBatch) -> bool {
        self.send_on(Some(port), batch).await
    }

    /// Shared body of `send` and `send_to`.
    async fn send_on(&mut self, port: Option<&str>, batch: RecordBatch) -> bool {
        let rows = batch.num_rows();
        let mut any = false;
        let mut listening = false;
        for link in self.links.iter_mut().filter(|l| l.port.as_deref() == port) {
            any = true;
            if link.open && link.tx.send(batch.clone()).await.is_err() {
                link.open = false;
            }
            listening |= link.open;
        }
        // Only records that went down a link count as sent, so end nodes show 0.
        if any {
            Stats::add(&self.stats.records_out, rows);
        }
        listening || !any
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{ArrayRef, Int64Array};

    use super::*;

    /// One-column batch with `n` rows.
    fn batch(n: i64) -> RecordBatch {
        let col: ArrayRef = Arc::new(Int64Array::from_iter_values(0..n));
        RecordBatch::try_from_iter([("n", col)]).expect("batch")
    }

    /// Batches reach every link on the right port and are counted once.
    #[tokio::test]
    async fn sends_to_matching_links() {
        let stats = Arc::new(Stats::default());
        let mut out = Output::new(stats.clone());
        let (a, mut ra) = mpsc::channel(4);
        let (b, mut rb) = mpsc::channel(4);
        let (y, mut ry) = mpsc::channel(4);
        out.connect(None, a);
        out.connect(None, b);
        out.connect(Some("yes"), y);
        assert!(out.send(batch(3)).await);
        assert!(out.send_to("yes", batch(2)).await);
        assert_eq!(ra.recv().await.map(|b| b.num_rows()), Some(3));
        assert_eq!(rb.recv().await.map(|b| b.num_rows()), Some(3));
        assert_eq!(ry.recv().await.map(|b| b.num_rows()), Some(2));
        assert_eq!(stats.records_out(), 5);
        // No link on this port: an end node keeps going, and nothing is counted.
        assert!(out.send_to("no", batch(1)).await);
        assert_eq!(stats.records_out(), 5);
    }

    /// When every target is gone, `send` says so; one live target is enough to go on.
    #[tokio::test]
    async fn reports_when_nobody_listens() {
        let mut out = Output::new(Arc::default());
        let (a, ra) = mpsc::channel(4);
        let (b, rb) = mpsc::channel(4);
        out.connect(None, a);
        out.connect(None, b);
        drop(ra);
        assert!(out.send(batch(1)).await);
        drop(rb);
        assert!(!out.send(batch(1)).await);
        assert!(!out.send(batch(1)).await);
    }

    /// Inputs count records and end when every sender is dropped.
    #[tokio::test]
    async fn input_counts_and_ends() {
        let stats = Arc::new(Stats::default());
        let (tx, rx) = mpsc::channel(4);
        let mut input = Input::new(Some(rx), stats.clone());
        tx.send(batch(4)).await.expect("send");
        drop(tx);
        assert_eq!(input.recv().await.map(|b| b.num_rows()), Some(4));
        assert!(input.recv().await.is_none());
        assert_eq!(stats.records_in(), 4);
        assert!(Input::new(None, stats).recv().await.is_none());
    }
}
