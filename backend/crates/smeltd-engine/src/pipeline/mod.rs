//! Pipeline executor: every node runs as its own tokio task, and every link
//! becomes a bounded channel, so a slow node makes its upstream wait
//! (backpressure) instead of piling records up in memory.
//!
//! A run ends when every node has returned. The first node that fails cancels
//! the rest, and so does the caller's [`CancellationToken`].
//!
//! Modules: [`node`] has the [`Node`] trait, [`io`] the channel ends and record
//! counters a node works with.

pub mod io;
mod node;

use std::sync::Arc;
use std::time::{Duration, Instant};

use smeltd_core::{Diagnostic, Diagnostics, Error, KeyPath, Result};
use smeltd_spec::{LinkKind, Pipeline};
use tokio::sync::mpsc;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;

pub use io::{Input, NodeIo, Output, Stats};
pub use node::{BATCH_ROWS, LINK_CAPACITY, Node, NodeFuture};

use crate::registry::Registry;
use crate::report::{StepReport, StepStatus};

/// How one node's task ended.
enum Outcome {
    /// `run` returned `Ok`.
    Done,
    /// `run` returned a problem.
    Failed(Diagnostic),
    /// Stopped by the cancel token before it finished.
    Cancelled,
}

/// Runs `p` to completion and returns one report per node, in file order.
///
/// # Errors
/// [`Error::InvalidDefinition`] if a node can't be built from its config.
/// Failures while running are not errors: they are in the step reports.
pub(crate) async fn execute(
    registry: &Registry,
    p: &Pipeline,
    cancel: &CancellationToken,
) -> Result<Vec<StepReport>> {
    let nodes = build(registry, p)?;
    let stats: Vec<Arc<Stats>> = p.nodes.iter().map(|_| Arc::default()).collect();
    let ios = wire(p, &stats);

    let mut tasks = JoinSet::new();
    let mut slots = std::collections::HashMap::with_capacity(nodes.len());
    for (i, (node, io)) in nodes.into_iter().zip(ios).enumerate() {
        let cancel = cancel.clone();
        let handle = tasks.spawn(async move {
            let started = Instant::now();
            let outcome = tokio::select! {
                result = node.run(io) => match result {
                    // Upstream nodes stop sending when the run is cancelled, so
                    // a node that ends after that saw only part of the data.
                    Ok(()) if cancel.is_cancelled() => Outcome::Cancelled,
                    Ok(()) => Outcome::Done,
                    Err(d) => Outcome::Failed(d),
                },
                () = cancel.cancelled() => Outcome::Cancelled,
            };
            (outcome, started.elapsed())
        });
        slots.insert(handle.id(), i);
    }

    let mut ends: Vec<Option<(Outcome, Duration)>> = p.nodes.iter().map(|_| None).collect();
    while let Some(joined) = tasks.join_next_with_id().await {
        let (slot, end) = match joined {
            Ok((id, end)) => (slots[&id], end),
            Err(e) => (
                slots[&e.id()],
                (
                    Outcome::Failed(
                        Diagnostic::error("This node stopped unexpectedly.")
                            .with_detail(e.to_string()),
                    ),
                    Duration::ZERO,
                ),
            ),
        };
        if matches!(end.0, Outcome::Failed(_)) {
            cancel.cancel();
        }
        ends[slot] = Some(end);
    }

    Ok(p.nodes
        .iter()
        .zip(ends)
        .zip(&stats)
        .map(|((n, end), stats)| {
            let (outcome, took) = end.unwrap_or((Outcome::Cancelled, Duration::ZERO));
            let (status, error) = match outcome {
                Outcome::Done => (StepStatus::Succeeded, None),
                Outcome::Cancelled => (StepStatus::Cancelled, None),
                Outcome::Failed(d) => (StepStatus::Failed, Some(d.at_step(&n.id))),
            };
            StepReport {
                id: n.id.clone(),
                step_type: n.node_type.clone(),
                status,
                records_in: stats.records_in(),
                records_out: stats.records_out(),
                duration_ms: millis(took),
                error,
            }
        })
        .collect())
}

/// Builds every node, collecting every config problem with its full key path.
fn build(registry: &Registry, p: &Pipeline) -> Result<Vec<Box<dyn Node>>> {
    let mut nodes = Vec::with_capacity(p.nodes.len());
    let mut problems = Diagnostics::new();
    for (i, n) in p.nodes.iter().enumerate() {
        match registry.build_node(&n.id, &n.node_type, &n.config) {
            Ok(node) => nodes.push(node),
            Err(d) => problems.push(d.under(&KeyPath::root().key("nodes").index(i))),
        }
    }
    if problems.is_empty() {
        Ok(nodes)
    } else {
        Err(Error::InvalidDefinition(problems))
    }
}

/// Creates one bounded channel per node that has incoming main links, and
/// connects every main link's sender to its source node's output.
///
/// Error links are not wired yet: no node rejects records so far.
fn wire(p: &Pipeline, stats: &[Arc<Stats>]) -> Vec<NodeIo> {
    let index = |id: &str| p.nodes.iter().position(|n| n.id == id);
    let mut senders = Vec::with_capacity(p.nodes.len());
    let mut receivers = Vec::with_capacity(p.nodes.len());
    for n in &p.nodes {
        let fed = p
            .links
            .iter()
            .any(|l| l.kind == LinkKind::Main && l.to == n.id);
        let (tx, rx) = if fed {
            let (tx, rx) = mpsc::channel(LINK_CAPACITY);
            (Some(tx), Some(rx))
        } else {
            (None, None)
        };
        senders.push(tx);
        receivers.push(rx);
    }
    let mut outputs: Vec<Output> = stats.iter().map(|s| Output::new(s.clone())).collect();
    for l in p.links.iter().filter(|l| l.kind == LinkKind::Main) {
        // Links were checked before running, so both ends exist.
        let (Some(from), Some(to)) = (index(&l.from), index(&l.to)) else {
            continue;
        };
        if let Some(tx) = &senders[to] {
            outputs[from].connect(l.port.as_deref(), tx.clone());
        }
    }
    // Only the links hold senders now, so a node's input ends when all of its
    // upstream nodes are done.
    drop(senders);
    p.nodes
        .iter()
        .zip(receivers)
        .zip(outputs)
        .zip(stats)
        .map(|(((n, rx), output), stats)| NodeIo {
            step: n.id.as_str().into(),
            input: Input::new(rx, stats.clone()),
            output,
        })
        .collect()
}

/// Whole milliseconds, saturating (a run longer than ~584 million years is fine).
fn millis(d: Duration) -> u64 {
    u64::try_from(d.as_millis()).unwrap_or(u64::MAX)
}
