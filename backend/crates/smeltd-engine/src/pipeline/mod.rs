//! Pipeline executor: every node runs as its own tokio task, and every link
//! becomes a bounded channel, so a slow node makes its upstream wait
//! (backpressure) instead of piling records up in memory.
//!
//! A node with `copies: N` runs as N tasks that share one input queue, so the
//! records are split between them. Its report sums all copies. With
//! `partition_by`, each copy gets its own queue instead and a router sends
//! records with equal key fields to the same copy (see [`partition`]).
//!
//! A run ends when every node has returned. The first node that fails cancels
//! the rest, and so does the cancel token of the run's [`NodeEnv`].
//!
//! A link with `input:` feeds a named info stream of its target (e.g. the
//! records a lookup node looks up in); every copy gets all of it.
//!
//! Records a node rejects go down its error links (`kind: error`) with the
//! error fields added; a node that rejects records without one fails.
//!
//! Modules: [`node`] has the [`Node`] trait, [`io`] the channel ends and record
//! counters a node works with, [`reject`] the rejected-record format.
//! [`run_detached`] runs one node on its own (benchmarks, previews).

mod detached;
mod env;
mod finished;
pub mod io;
mod node;
mod partition;
pub mod reject;

use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow_array::RecordBatch;
use async_channel::{Receiver, Sender};
use smeltd_core::{Diagnostic, Diagnostics, Error, KeyPath, Result};
use smeltd_spec::{LinkKind, Pipeline};
use tokio::task::JoinSet;
use tracing::Instrument;

pub use detached::{
    Detached, run_detached, run_detached_after, run_detached_in_task, run_detached_info,
    run_detached_rejecting, run_detached_streams,
};
pub use env::{NodeEnv, SubPorts};
pub use finished::Finished;
pub use io::{InfoInputs, Input, NodeIo, Output, Stats};
pub use node::{BATCH_ROWS, LINK_CAPACITY, Node, NodeFuture};
use partition::Partitioner;
pub use reject::{ERROR_CODE, ERROR_FIELD, ERROR_MESSAGE, Rejection};

use crate::debug::Debugger;
use crate::observe::Observer;
use crate::registry::Registry;
use crate::report::{StepReport, StepStatus, throughput};
use crate::result::ResultIo;
use crate::vars::RunVars;

/// How one node's task ended. Variants are ordered from best to worst.
enum Outcome {
    /// `run` returned `Ok`.
    Done,
    /// Stopped by the cancel token before it finished.
    Cancelled,
    /// `run` returned a problem.
    Failed(Diagnostic),
}

impl Outcome {
    /// Rank used to keep the worst outcome over a node's copies.
    fn rank(&self) -> u8 {
        match self {
            Self::Done => 0,
            Self::Cancelled => 1,
            Self::Failed(_) => 2,
        }
    }
}

/// Runs `p` to completion and returns one report per node, in file order.
/// Every node shares `result` (see [`crate::result`]), `vars` and `env`,
/// whose token cancels the run; with `debug`, nodes pause at its
/// breakpoints.
///
/// # Errors
/// [`Error::InvalidDefinition`] if a node can't be built from its config.
/// Failures while running are not errors: they are in the step reports.
pub(crate) async fn execute(
    p: &Pipeline,
    result: &Arc<ResultIo>,
    vars: &Arc<RunVars>,
    env: &Arc<NodeEnv>,
    obs: &dyn Observer,
    debug: Option<&Arc<Debugger>>,
) -> Result<Vec<StepReport>> {
    if debug.is_none()
        && let Some(reports) =
            crate::datafusion_exec::try_execute(p, result, vars, env, obs).await?
    {
        return Ok(reports);
    }
    execute_streaming(p, result, vars, env, obs, debug).await
}

/// Runs `p` using the standard per-node streaming graph executor.
pub(crate) async fn execute_streaming(
    p: &Pipeline,
    result: &Arc<ResultIo>,
    vars: &Arc<RunVars>,
    env: &Arc<NodeEnv>,
    obs: &dyn Observer,
    debug: Option<&Arc<Debugger>>,
) -> Result<Vec<StepReport>> {
    let nodes = build(&env.registry, p)?;
    execute_built(p, nodes, result, vars, env, obs, debug).await
}

/// Second half of [`execute`]: runs nodes already built from `p`, one list
/// of copies per node in file order. Previews use it to swap in a node
/// that isn't in the registry.
pub(crate) async fn execute_built(
    p: &Pipeline,
    nodes: Vec<Vec<Box<dyn Node>>>,
    result: &Arc<ResultIo>,
    vars: &Arc<RunVars>,
    env: &Arc<NodeEnv>,
    obs: &dyn Observer,
    debug: Option<&Arc<Debugger>>,
) -> Result<Vec<StepReport>> {
    // Every pipeline gets its own finish signals, children included.
    let env = &Arc::new((**env).clone().with_finished(Finished::new(p)));
    let cancel = &env.cancel;
    let stats: Vec<Arc<Stats>> = p.nodes.iter().map(|_| Arc::default()).collect();
    let (ios, routers) = wire(p, &stats, result, vars, env, debug);
    let named: Vec<(String, Arc<Stats>)> = p
        .nodes
        .iter()
        .zip(&stats)
        .map(|(n, s)| (n.id.clone(), Arc::clone(s)))
        .collect();
    obs.counters(&named);
    // Copies still going per node, so a node is reported when its last
    // copy ends.
    let mut left: Vec<usize> = nodes
        .iter()
        .zip(&routers)
        .map(|(c, r)| c.len() + usize::from(r.is_some()))
        .collect();

    let mut tasks = JoinSet::new();
    let mut slots = std::collections::HashMap::new();
    for (i, (copies, router)) in nodes.into_iter().zip(ios).zip(routers).enumerate() {
        obs.step_started(&p.nodes[i].id);
        let n = &p.nodes[i];
        // The router is part of the node: its failure is the node's.
        let runs = copies
            .0
            .into_iter()
            .zip(copies.1)
            .map(|(node, io)| node.run(io))
            .chain(router.map(|r| -> NodeFuture { Box::pin(r.run()) }));
        for (copy, run) in runs.enumerate() {
            let cancel = cancel.clone();
            // Child of the caller's run span, so every line a node writes
            // names its run and step, and filters like
            // `[node{step=load}]=debug` reach one node.
            let span = tracing::info_span!("node", step = %n.id, r#type = %n.node_type, copy);
            let handle = tasks.spawn(
                async move {
                    let started = Instant::now();
                    let outcome = tokio::select! {
                        result = run => match result {
                            // Upstream nodes stop sending when the run is cancelled, so
                            // a node that ends after that saw only part of the data.
                            Ok(()) if cancel.is_cancelled() => Outcome::Cancelled,
                            Ok(()) => Outcome::Done,
                            Err(d) => Outcome::Failed(d),
                        },
                        () = cancel.cancelled() => Outcome::Cancelled,
                    };
                    (outcome, started.elapsed())
                }
                .instrument(span),
            );
            slots.insert(handle.id(), i);
        }
    }

    // Worst outcome and longest time over a node's copies.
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
        ends[slot] = Some(match ends[slot].take() {
            None => end,
            Some((was, took)) => {
                let worst = if end.0.rank() > was.rank() {
                    end.0
                } else {
                    was
                };
                (worst, took.max(end.1))
            }
        });
        left[slot] -= 1;
        if left[slot] == 0 {
            env.finished.finish(slot);
            obs.step_finished(&step_report(
                &p.nodes[slot],
                ends[slot].as_ref(),
                &stats[slot],
            ));
        }
    }

    Ok(p.nodes
        .iter()
        .zip(&ends)
        .zip(&stats)
        .map(|((n, end), stats)| step_report(n, end.as_ref(), stats))
        .collect())
}

/// The report of node `n` from how its copies ended (`None`: it never ran,
/// so it counts as cancelled) and its counters.
fn step_report(
    n: &smeltd_spec::Node,
    end: Option<&(Outcome, Duration)>,
    stats: &Stats,
) -> StepReport {
    let (outcome, took) = end.map_or((&Outcome::Cancelled, Duration::ZERO), |(o, t)| (o, *t));
    let (status, error) = match outcome {
        Outcome::Done => (StepStatus::Succeeded, None),
        Outcome::Cancelled => (StepStatus::Cancelled, None),
        Outcome::Failed(d) => (StepStatus::Failed, Some(d.clone().at_step(&n.id))),
    };
    StepReport {
        id: n.id.clone(),
        step_type: n.node_type.clone(),
        status,
        records_in: stats.records_in(),
        records_out: stats.records_out(),
        records_error: stats.records_error(),
        records_per_sec: throughput(
            stats.records_in(),
            stats.records_out(),
            stats.records_error(),
            took,
        ),
        duration_ms: millis(took),
        runs: None,
        error,
        retries: Vec::new(),
        children: stats.children().snapshot(),
    }
}

/// Builds every copy of every node, collecting every config problem with its
/// full key path. Copies are built from the same config, so only the first
/// copy's problems are reported.
fn build(registry: &Registry, p: &Pipeline) -> Result<Vec<Vec<Box<dyn Node>>>> {
    let mut nodes = Vec::with_capacity(p.nodes.len());
    let mut problems = Diagnostics::new();
    for (i, n) in p.nodes.iter().enumerate() {
        let built: std::result::Result<Vec<_>, _> = (0..n.copies.max(1))
            .map(|_| registry.build_node(&n.id, &n.node_type, &n.config))
            .collect();
        match built {
            Ok(copies) => nodes.push(copies),
            Err(d) => problems.push(d.under(&KeyPath::root().key("nodes").index(i))),
        }
    }
    if problems.is_empty() {
        Ok(nodes)
    } else {
        Err(Error::InvalidDefinition(problems))
    }
}

/// Turns links into channels and returns each node's copies, in order.
///
/// A node gets one bounded main queue shared by its copies, so each main batch
/// reaches one copy. Each named info input with links gets one queue per copy,
/// and every link into it sends to all of them, so every copy sees the whole
/// info stream. Main links become outputs on their port, error links error
/// outputs; either kind may feed a main or an info input.
fn wire(
    p: &Pipeline,
    stats: &[Arc<Stats>],
    result: &Arc<ResultIo>,
    vars: &Arc<RunVars>,
    env: &Arc<NodeEnv>,
    debug: Option<&Arc<Debugger>>,
) -> (Vec<Vec<NodeIo>>, Vec<Option<Partitioner>>) {
    let index = |id: &str| p.nodes.iter().position(|n| n.id == id);
    let copies = |n: &smeltd_spec::Node| n.copies.max(1) as usize;
    let mut main_tx = Vec::with_capacity(p.nodes.len());
    let mut main_rx = Vec::with_capacity(p.nodes.len());
    // Per node: separate main streams, for `SEPARATE_INPUTS` nodes.
    let mut separate: Vec<Vec<NamedRx>> = vec![Vec::new(); p.nodes.len()];
    // Per node: (input name, one channel per copy).
    let mut info: Vec<Vec<InfoQueue>> = Vec::with_capacity(p.nodes.len());
    for n in &p.nodes {
        let into = || p.links.iter().filter(|l| l.to == n.id);
        let split = env.registry.separate_inputs(&n.node_type);
        let (tx, rx) = if !split && into().any(|l| l.input.is_none()) {
            let (tx, rx) = async_channel::bounded(LINK_CAPACITY);
            (Some(tx), Some(rx))
        } else {
            (None, None)
        };
        main_tx.push(tx);
        main_rx.push(rx);
        let mut queues: Vec<InfoQueue> = Vec::new();
        for name in into().filter_map(|l| l.input.as_deref()) {
            if !queues.iter().any(|(q, _)| &**q == name) {
                let chans = (0..copies(n))
                    .map(|_| async_channel::bounded(LINK_CAPACITY))
                    .collect();
                queues.push((name.into(), chans));
            }
        }
        info.push(queues);
    }
    let mut outputs: Vec<Vec<Output>> = p
        .nodes
        .iter()
        .zip(stats)
        .map(|(n, s)| {
            (0..copies(n))
                .map(|_| {
                    let mut out = Output::new(n.movement, s.clone());
                    out.set_watch(debug.and_then(|d| d.watchpoint(&n.id)));
                    out
                })
                .collect()
        })
        .collect();
    for l in &p.links {
        // Links were checked before running, so both ends exist.
        let (Some(from), Some(to)) = (index(&l.from), index(&l.to)) else {
            continue;
        };
        let txs: Vec<_> = match l.input.as_deref() {
            None if env.registry.separate_inputs(&p.nodes[to].node_type) => {
                let (tx, rx) = async_channel::bounded(LINK_CAPACITY);
                let label: Box<str> = match l.port.as_deref() {
                    Some(port) => format!("{}:{port}", l.from).into(),
                    None => l.from.as_str().into(),
                };
                separate[to].push((label, rx));
                vec![tx]
            }
            None => main_tx[to].iter().cloned().collect(),
            Some(name) => info[to]
                .iter()
                .find(|(q, _)| &**q == name)
                .map(|(_, chans)| chans.iter().map(|(tx, _)| tx.clone()).collect())
                .unwrap_or_default(),
        };
        for out in &mut outputs[from] {
            match l.kind {
                LinkKind::Main => out.connect_all(l.port.as_deref(), txs.clone()),
                LinkKind::Error => out.connect_error(txs.clone()),
            }
        }
    }
    // Only the links hold senders now, so an input ends when all of its
    // upstream nodes are done.
    drop(main_tx);
    let mut routers = Vec::with_capacity(p.nodes.len());
    // Per node, the main queue of each copy: the shared one, or with
    // `partition_by` one per copy that its router fills.
    let copy_rx: Vec<Vec<Option<Receiver<RecordBatch>>>> = main_rx
        .into_iter()
        .zip(&p.nodes)
        .map(|(rx, n)| match rx {
            Some(rx) if partitioned(n) => {
                let (txs, rxs): (Vec<_>, Vec<_>) = (0..copies(n))
                    .map(|_| async_channel::bounded(LINK_CAPACITY))
                    .unzip();
                routers.push(Some(Partitioner::new(&n.partition_by, rx, txs)));
                rxs.into_iter().map(Some).collect()
            }
            rx => {
                routers.push(None);
                vec![rx; copies(n)]
            }
        })
        .collect();
    let mut info_rx: Vec<Vec<Vec<NamedRx>>> = info
        .into_iter()
        .zip(&p.nodes)
        .map(|(queues, n)| {
            let mut per_copy: Vec<Vec<_>> = (0..copies(n)).map(|_| Vec::new()).collect();
            for (name, chans) in queues {
                for (c, (_, rx)) in chans.into_iter().enumerate() {
                    per_copy[c].push((name.clone(), rx));
                }
            }
            per_copy
        })
        .collect();
    let ios = p
        .nodes
        .iter()
        .enumerate()
        .zip(copy_rx)
        .zip(outputs)
        .map(|(((i, n), rxs), outputs)| {
            let stats = &stats[i];
            outputs
                .into_iter()
                .zip(std::mem::take(&mut info_rx[i]))
                .zip(rxs)
                .map(|((output, streams), rx)| NodeIo {
                    step: n.id.as_str().into(),
                    input: Input::new(rx, stats.clone()),
                    streams: std::mem::take(&mut separate[i])
                        .into_iter()
                        .map(|(name, rx)| (name, Input::new(Some(rx), stats.clone())))
                        .collect(),
                    info: InfoInputs::new(
                        streams
                            .into_iter()
                            .map(|(name, rx)| (name, Input::new(Some(rx), stats.clone())))
                            .collect(),
                        stats.clone(),
                    ),
                    output,
                    result: Arc::clone(result),
                    vars: Arc::clone(vars),
                    env: Arc::clone(env),
                })
                .collect()
        })
        .collect();
    (ios, routers)
}

/// True when `n` splits its input between several copies by key.
fn partitioned(n: &smeltd_spec::Node) -> bool {
    n.copies > 1 && !n.partition_by.is_empty()
}

/// One info queue of one copy: input name and its receiving end.
type NamedRx = (Box<str>, Receiver<RecordBatch>);

/// One named info input of a node: its name and a channel per copy.
type InfoQueue = (Box<str>, Vec<(Sender<RecordBatch>, Receiver<RecordBatch>)>);

/// Whole milliseconds, saturating (a run longer than ~584 million years is fine).
fn millis(d: Duration) -> u64 {
    u64::try_from(d.as_millis()).unwrap_or(u64::MAX)
}
