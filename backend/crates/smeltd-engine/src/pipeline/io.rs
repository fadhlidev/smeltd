//! Node inputs and outputs: the ends of the bounded channels that links become
//! at run time, plus the record counters shown in the run report.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use arrow_array::RecordBatch;
use async_channel::{Receiver, Sender};
use smeltd_core::Diagnostic;
use smeltd_spec::Movement;

use crate::debug::Watchpoint;
use crate::report::Children;
use crate::result::ResultIo;
use crate::vars::RunVars;

use super::env::NodeEnv;
use super::reject::{Rejection, rejected_batch, uncaught};

/// Records that went in and out of one node. Updated by [`Input`] and
/// [`Output`], read by the executor once the node is done.
#[derive(Debug, Default)]
pub struct Stats {
    /// Records received from every input link.
    records_in: AtomicU64,
    /// Records sent, counted once per batch however many links receive it.
    records_out: AtomicU64,
    /// Records rejected down an error link.
    records_error: AtomicU64,
    /// Steps of the definitions the node runs, if it runs any.
    children: Children,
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

    /// Records rejected so far.
    pub fn records_error(&self) -> u64 {
        self.records_error.load(Ordering::Relaxed)
    }

    /// Steps of the definitions the node ran, merged over its copies.
    pub fn children(&self) -> &Children {
        &self.children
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
    /// Per-link main streams (label, input) for nodes with
    /// [`NodeSpec::SEPARATE_INPUTS`](crate::registry::NodeSpec::SEPARATE_INPUTS);
    /// empty for all other nodes.
    pub streams: Vec<(Box<str>, Input)>,
    /// Named info streams (links with `input:`), each delivered whole to every copy.
    pub info: InfoInputs,
    /// Main links out of the node.
    pub output: Output,
    /// The run's result: the previous workflow task's records and files, and
    /// what this run hands on (see [`crate::result`]).
    pub result: Arc<ResultIo>,
    /// The run's variables, to read and set (see [`crate::vars::RunVars`]).
    pub vars: Arc<RunVars>,
    /// Step types, run context and cancel token (see [`NodeEnv`]).
    pub env: Arc<NodeEnv>,
}

/// The named info streams of one node copy. A node takes each one it declared
/// in [`NodeSpec::INPUTS`](crate::registry::NodeSpec::INPUTS).
pub struct InfoInputs {
    /// Info streams that have links, by input name.
    streams: Vec<(Box<str>, Input)>,
    /// Counter for `records_in`, for streams nothing links into.
    stats: Arc<Stats>,
}

impl InfoInputs {
    /// Builds the info streams of one copy.
    pub(crate) fn new(streams: Vec<(Box<str>, Input)>, stats: Arc<Stats>) -> Self {
        Self { streams, stats }
    }

    /// Takes the stream named `name`. One with no link into it (or taken
    /// already) is empty: its `recv` returns `None` right away.
    pub fn take(&mut self, name: &str) -> Input {
        match self.streams.iter().position(|(n, _)| &**n == name) {
            Some(i) => self.streams.swap_remove(i).1,
            None => Input::new(None, self.stats.clone()),
        }
    }
}

/// Receiving end shared by every link into a node. Copies of a node share
/// one queue, so each batch reaches exactly one copy.
pub struct Input {
    /// `None` when nothing links into the node (a source).
    rx: Option<Receiver<RecordBatch>>,
    /// Counter for `records_in`.
    stats: Arc<Stats>,
}

impl Input {
    /// Builds an input. `rx` is `None` for nodes without incoming links.
    pub(crate) fn new(rx: Option<Receiver<RecordBatch>>, stats: Arc<Stats>) -> Self {
        Self { rx, stats }
    }

    /// True when nothing links into the node, so it starts the flow itself.
    pub fn is_source(&self) -> bool {
        self.rx.is_none()
    }

    /// Next batch, or `None` once every upstream node is done (right away for
    /// a node without inputs).
    pub async fn recv(&mut self) -> Option<RecordBatch> {
        let batch = self.rx.as_ref()?.recv().await.ok()?;
        Stats::add(&self.stats.records_in, batch.num_rows());
        // Per batch, never per record; costs one cached check when off.
        tracing::trace!(records = batch.num_rows(), "batch received");
        Some(batch)
    }
}

/// One outgoing link.
struct OutLink {
    /// Port the link leaves from, `None` for the node's single output.
    port: Option<Box<str>>,
    /// Channels into the target node: its shared main queue, or one info
    /// queue per copy (every copy gets every batch).
    txs: Vec<Sender<RecordBatch>>,
    /// False once the target stopped reading.
    open: bool,
}

impl OutLink {
    /// Link from `port` into the given channels.
    fn new(port: Option<&str>, txs: Vec<Sender<RecordBatch>>) -> Self {
        Self {
            port: port.map(Into::into),
            txs,
            open: true,
        }
    }

    /// Sends `batch` into every channel, waiting while one is full. The link
    /// closes once no channel takes batches any more. Returns whether it is open.
    async fn send(&mut self, batch: &RecordBatch) -> bool {
        if self.open {
            let mut any = false;
            for tx in &self.txs {
                any |= tx.send(batch.clone()).await.is_ok();
            }
            self.open = any;
        }
        self.open
    }
}

/// Sending side of a node. With [`Movement::Copy`] every link on a port gets
/// every batch (batches are reference counted, so the copy is cheap); with
/// [`Movement::Distribute`] the links on a port take turns.
pub struct Output {
    /// Outgoing main links.
    links: Vec<OutLink>,
    /// How batches spread over the links of one port.
    movement: Movement,
    /// Turn counter for [`Movement::Distribute`].
    turn: usize,
    /// Error links; every one gets every rejected batch.
    errors: Vec<OutLink>,
    /// Counter for `records_out`.
    stats: Arc<Stats>,
    /// Breakpoint on this node, checked before each batch goes out.
    watch: Option<Watchpoint>,
}

impl NodeIo {
    /// Where a node that runs other definitions adds their step reports;
    /// they show under the node in the run report.
    pub fn children(&self) -> &Children {
        self.output.stats.children()
    }
}

impl Output {
    /// Builds an output with no links.
    pub(crate) fn new(movement: Movement, stats: Arc<Stats>) -> Self {
        Self {
            links: Vec::new(),
            movement,
            turn: 0,
            errors: Vec::new(),
            stats,
            watch: None,
        }
    }

    /// Pauses the run before sending records that match `watch`.
    pub(crate) fn set_watch(&mut self, watch: Option<Watchpoint>) {
        self.watch = watch;
    }

    /// Adds a link leaving from `port` (`None` = the single output).
    #[cfg(test)]
    pub(crate) fn connect(&mut self, port: Option<&str>, tx: Sender<RecordBatch>) {
        self.connect_all(port, vec![tx]);
    }

    /// Adds a link leaving from `port` whose every batch goes into all of
    /// `txs` (the info queues of every copy of the target).
    pub(crate) fn connect_all(&mut self, port: Option<&str>, txs: Vec<Sender<RecordBatch>>) {
        self.links.push(OutLink::new(port, txs));
    }

    /// Adds an error link into the given channels.
    pub(crate) fn connect_error(&mut self, txs: Vec<Sender<RecordBatch>>) {
        self.errors.push(OutLink::new(None, txs));
    }

    /// Sends the `rows` of `batch` the node could not handle down every error
    /// link, with the error fields added (see [`super::reject`]). Rejected
    /// records count as errors, not as output. Returns `false` when error links
    /// exist but none is listening any more. An empty `rows` sends nothing.
    ///
    /// # Errors
    /// When the node has no error link (the rejection fails the node, naming
    /// the first problem), or a rejection points past the batch.
    pub async fn reject(
        &mut self,
        batch: &RecordBatch,
        rows: &[Rejection],
    ) -> Result<bool, Diagnostic> {
        if rows.is_empty() {
            return Ok(true);
        }
        if self.errors.is_empty() {
            return Err(uncaught(rows));
        }
        let rejected = rejected_batch(batch, rows)?;
        let mut delivered = false;
        for link in &mut self.errors {
            delivered |= link.send(&rejected).await;
        }
        if delivered {
            Stats::add(&self.stats.records_error, rows.len());
            tracing::trace!(records = rows.len(), "batch rejected");
        }
        Ok(delivered)
    }

    /// Sends `batch` to every link of the single output, waiting while a
    /// target's buffer is full. Returns `false` when links exist but none is
    /// listening any more, so the node can stop producing. A node without
    /// outgoing links (an end node) always gets `true`.
    pub async fn send(&mut self, batch: RecordBatch) -> bool {
        self.send_on(None, batch).await
    }

    /// True when at least one link leaves from `port`, so a node can skip
    /// preparing records nobody receives.
    pub fn is_linked(&self, port: &str) -> bool {
        self.links.iter().any(|l| l.port.as_deref() == Some(port))
    }

    /// Like [`Output::send`], for the links leaving from the named `port`.
    pub async fn send_to(&mut self, port: &str, batch: RecordBatch) -> bool {
        self.send_on(Some(port), batch).await
    }

    /// Shared body of `send` and `send_to`.
    async fn send_on(&mut self, port: Option<&str>, batch: RecordBatch) -> bool {
        // Counted instead of collected: this runs once per batch, so no allocation.
        let on_port = self
            .links
            .iter()
            .filter(|l| l.port.as_deref() == port)
            .count();
        if on_port == 0 {
            // End node, or nothing linked to this port: nothing to count.
            return true;
        }
        // Records about to go down a link; one branch when no breakpoint.
        if let Some(w) = &mut self.watch
            && !w.check(port, &batch).await
        {
            self.watch = None;
        }
        let rows = batch.num_rows();
        let delivered = match self.movement {
            Movement::Copy => {
                let mut any = false;
                for i in 0..self.links.len() {
                    if self.links[i].port.as_deref() == port {
                        any |= self.links[i].send(&batch).await;
                    }
                }
                any
            }
            Movement::Distribute => self.deliver_to_next(port, on_port, batch).await,
        };
        // Only records that went down a link count as sent, so end nodes show 0.
        if delivered {
            Stats::add(&self.stats.records_out, rows);
            tracing::trace!(records = rows, port, "batch sent");
        }
        delivered
    }

    /// Sends to the next open link of `port` in turn (`on_port` links there),
    /// skipping links whose target stopped reading. Returns `false` when none
    /// is open.
    async fn deliver_to_next(
        &mut self,
        port: Option<&str>,
        on_port: usize,
        batch: RecordBatch,
    ) -> bool {
        for _ in 0..on_port {
            let nth = self.turn % on_port;
            self.turn = self.turn.wrapping_add(1);
            let Some(i) = self
                .links
                .iter()
                .enumerate()
                .filter(|(_, l)| l.port.as_deref() == port)
                .nth(nth)
                .map(|(i, _)| i)
            else {
                return false;
            };
            if self.links[i].send(&batch).await {
                return true;
            }
        }
        false
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{ArrayRef, Int64Array};

    use super::*;
    use crate::pipeline::reject::{ERROR_CODE, ERROR_FIELD, ERROR_MESSAGE};

    /// One-column batch with `n` rows.
    fn batch(n: i64) -> RecordBatch {
        let col: ArrayRef = Arc::new(Int64Array::from_iter_values(0..n));
        RecordBatch::try_from_iter([("n", col)]).expect("batch")
    }

    /// Batches reach every link on the right port and are counted once.
    #[tokio::test]
    async fn sends_to_matching_links() {
        let stats = Arc::new(Stats::default());
        let mut out = Output::new(Movement::Copy, stats.clone());
        let (a, ra) = async_channel::bounded(4);
        let (b, rb) = async_channel::bounded(4);
        let (y, ry) = async_channel::bounded(4);
        out.connect(None, a);
        out.connect(None, b);
        out.connect(Some("yes"), y);
        assert!(out.send(batch(3)).await);
        assert!(out.send_to("yes", batch(2)).await);
        assert_eq!(ra.recv().await.ok().map(|b| b.num_rows()), Some(3));
        assert_eq!(rb.recv().await.ok().map(|b| b.num_rows()), Some(3));
        assert_eq!(ry.recv().await.ok().map(|b| b.num_rows()), Some(2));
        assert!(out.is_linked("yes"));
        assert!(!out.is_linked("no"));
        assert_eq!(stats.records_out(), 5);
        // No link on this port: an end node keeps going, and nothing is counted.
        assert!(out.send_to("no", batch(1)).await);
        assert_eq!(stats.records_out(), 5);
    }

    /// When every target is gone, `send` says so; one live target is enough to go on.
    #[tokio::test]
    async fn reports_when_nobody_listens() {
        let mut out = Output::new(Movement::Copy, Arc::default());
        let (a, ra) = async_channel::bounded(4);
        let (b, rb) = async_channel::bounded(4);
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
        let (tx, rx) = async_channel::bounded(4);
        let mut input = Input::new(Some(rx), stats.clone());
        tx.send(batch(4)).await.expect("send");
        drop(tx);
        assert_eq!(input.recv().await.map(|b| b.num_rows()), Some(4));
        assert!(input.recv().await.is_none());
        assert_eq!(stats.records_in(), 4);
        assert!(Input::new(None, stats).recv().await.is_none());
    }

    /// Text values of column `name`, nulls as `None`.
    fn texts(b: &RecordBatch, name: &str) -> Vec<Option<String>> {
        let col = b.column_by_name(name).expect("column");
        let col = col
            .as_any()
            .downcast_ref::<arrow_array::StringArray>()
            .expect("utf8");
        col.iter().map(|v| v.map(str::to_owned)).collect()
    }

    /// Rejected rows go down every error link with the three error fields
    /// added, and are counted as errors, not as output.
    #[tokio::test]
    async fn rejects_to_error_links() {
        let stats = Arc::new(Stats::default());
        let mut out = Output::new(Movement::Distribute, stats.clone());
        let (e1, r1) = async_channel::bounded(4);
        let (e2, r2) = async_channel::bounded(4);
        out.connect_error(vec![e1]);
        out.connect_error(vec![e2]);
        let rows = [
            Rejection::new(1, "bad_value", "not a number").on_field("n"),
            Rejection::new(3, "too_big", "over the limit"),
        ];
        assert_eq!(out.reject(&batch(4), &rows).await, Ok(true));
        for rx in [r1, r2] {
            let got = rx.try_recv().expect("rejected batch");
            assert_eq!(got.num_rows(), 2);
            let n = got
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("n");
            assert_eq!(n.values(), &[1, 3]);
            assert_eq!(
                texts(&got, ERROR_CODE),
                [Some("bad_value".into()), Some("too_big".into())]
            );
            assert_eq!(
                texts(&got, ERROR_MESSAGE),
                [Some("not a number".into()), Some("over the limit".into())]
            );
            assert_eq!(texts(&got, ERROR_FIELD), [Some("n".into()), None]);
        }
        assert_eq!((stats.records_out(), stats.records_error()), (0, 2));
        // Nothing to reject: no batch is sent.
        assert_eq!(out.reject(&batch(4), &[]).await, Ok(true));
    }

    /// Records rejected twice keep one set of error fields, holding the latest error.
    #[tokio::test]
    async fn rejecting_again_replaces_error_fields() {
        let mut out = Output::new(Movement::Copy, Arc::default());
        let (e, r) = async_channel::bounded(4);
        out.connect_error(vec![e]);
        let first = [Rejection::new(0, "a", "first")];
        out.reject(&batch(1), &first).await.expect("first");
        let once = r.try_recv().expect("batch");
        out.reject(&once, &[Rejection::new(0, "b", "second")])
            .await
            .expect("second");
        let twice = r.try_recv().expect("batch");
        assert_eq!(twice.num_columns(), 4, "{:?}", twice.schema());
        assert_eq!(texts(&twice, ERROR_CODE), [Some("b".into())]);
    }

    /// Without an error link a rejection is a node failure that names the
    /// first problem; a closed error link means nobody listens any more.
    #[tokio::test]
    async fn rejecting_without_error_link_fails() {
        let stats = Arc::new(Stats::default());
        let mut out = Output::new(Movement::Copy, stats.clone());
        let rows = [
            Rejection::new(0, "bad_value", "\"n\" is not a number").on_field("n"),
            Rejection::new(1, "bad_value", "x"),
        ];
        let err = out.reject(&batch(2), &rows).await.expect_err("no link");
        assert_eq!(
            err.summary,
            "2 records failed and there is no error link to catch them. First problem: \"n\" is not a number"
        );
        assert_eq!(
            err.detail.as_deref(),
            Some("error_code=bad_value, error_field=n, row 0 of the batch")
        );
        assert_eq!(stats.records_error(), 0);

        let (e, r) = async_channel::bounded(4);
        out.connect_error(vec![e]);
        drop(r);
        assert_eq!(out.reject(&batch(2), &rows[..1]).await, Ok(false));
    }

    /// A rejection pointing past the batch is a bug in the node, reported as such.
    #[tokio::test]
    async fn rejecting_a_missing_row_fails() {
        let mut out = Output::new(Movement::Copy, Arc::default());
        let (e, _r) = async_channel::bounded(4);
        out.connect_error(vec![e]);
        let err = out
            .reject(&batch(2), &[Rejection::new(5, "x", "y")])
            .await
            .expect_err("out of range");
        assert_eq!(
            err.summary,
            "This node rejected a record that does not exist."
        );
    }

    /// With distribute, links take turns and a closed link is skipped.
    #[tokio::test]
    async fn distributes_in_turns() {
        let stats = Arc::new(Stats::default());
        let mut out = Output::new(Movement::Distribute, stats.clone());
        let (a, ra) = async_channel::bounded(4);
        let (b, rb) = async_channel::bounded(4);
        out.connect(None, a);
        out.connect(None, b);
        for n in 1..=3 {
            assert!(out.send(batch(n)).await);
        }
        assert_eq!((ra.len(), rb.len()), (2, 1));
        assert_eq!(stats.records_out(), 6);
        drop(ra);
        assert!(out.send(batch(1)).await);
        assert!(out.send(batch(1)).await);
        assert_eq!(rb.len(), 3);
        drop(rb);
        assert!(!out.send(batch(1)).await);
        assert_eq!(stats.records_out(), 8);
    }
}
