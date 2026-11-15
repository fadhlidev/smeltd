//! Runtime side of a pipeline node: the [`Node`] trait and the sizes every
//! node shares.
//!
//! Records travel as Arrow [`RecordBatch`](arrow_array::RecordBatch)es. The
//! choice and the numbers behind it are in `docs/benchmarks.md`.

use std::future::Future;
use std::pin::Pin;

use smeltd_core::Diagnostic;

use super::io::NodeIo;

/// Records per batch a source node should aim for. Bigger batches cut the
/// per-batch cost (channel hop, kernel call); 8192 was the fastest size in the
/// batch format benchmark without holding much memory per link.
pub const BATCH_ROWS: usize = 8192;

/// Batches a link buffers before the sender waits (backpressure). With
/// [`BATCH_ROWS`] this caps one link at ~64k records in flight.
pub const LINK_CAPACITY: usize = 8;

/// What [`Node::run`] returns: done, or one problem worded for the user.
pub type NodeFuture = Pin<Box<dyn Future<Output = Result<(), Diagnostic>> + Send>>;

/// A built, ready-to-run node. One instance runs as one tokio task per run.
///
/// `run` reads batches from `io.input` until it returns `None`, writes batches
/// to `io.output`, and returns when it has nothing more to send. It should stop
/// early when [`Output::send`](super::io::Output::send) returns `false`, since
/// nobody downstream is listening any more. Cancellation is handled by the
/// executor, so nodes don't need to check for it.
pub trait Node: Send + 'static {
    /// Runs the node to completion.
    fn run(self: Box<Self>, io: NodeIo) -> NodeFuture;
}
