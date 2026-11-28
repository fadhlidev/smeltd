//! Preview: the first records one node of a pipeline sends, without running
//! the rest of the pipeline.
//!
//! Only the node and the nodes it reads from (directly or through other
//! nodes, info streams and error links included) run, so nothing downstream
//! writes a file or a table. A collecting node is linked to the chosen output
//! and stops the run as soon as it holds `limit` records, so a preview of a
//! huge source stays quick. The normal executor does the work, so a preview
//! shows exactly what a run would send; nothing is added to its hot path.

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex, PoisonError};

use arrow_array::RecordBatch;
use smeltd_core::{Diagnostic, Error, KeyPath, Result};
use smeltd_spec::suggest;
use smeltd_spec::{Definition, Link, LinkKind, Movement, Pipeline};
use tokio_util::sync::CancellationToken;

use crate::pipeline::{self, Node, NodeFuture, NodeIo};
use crate::registry::Registry;
use crate::report::{StepReport, StepStatus};
use crate::vars::RunContext;

/// Id of the collecting node. Not a valid step id, so it can't clash.
const TAP_ID: &str = "<preview>";

/// What to preview.
#[derive(Debug, Clone)]
pub struct PreviewRequest {
    /// Id of the node whose output is shown.
    pub node: String,
    /// Output port, for nodes with several outputs.
    pub port: Option<String>,
    /// Show the records the node rejects (its error output) instead.
    pub errors: bool,
    /// Most records to collect.
    pub limit: usize,
}

/// Records collected by a preview, plus what each node that ran did.
#[derive(Debug)]
pub struct Preview {
    /// The records, in arrival order, `limit` at most.
    pub batches: Vec<RecordBatch>,
    /// Whether the node's output ended before `limit` was reached, so the
    /// batches hold everything it sends.
    pub complete: bool,
    /// Reports of the nodes that ran (the node and its upstream), file order.
    /// Nodes stopped because the preview had enough say `cancelled`.
    pub steps: Vec<StepReport>,
    /// Whether the caller's cancel token stopped the preview.
    pub cancelled: bool,
}

impl Preview {
    /// Number of collected records.
    pub fn rows(&self) -> usize {
        self.batches.iter().map(RecordBatch::num_rows).sum()
    }

    /// The first problem of a node that failed, if any.
    pub fn failure(&self) -> Option<&Diagnostic> {
        self.steps
            .iter()
            .find(|s| s.status == StepStatus::Failed)
            .and_then(|s| s.error.as_ref())
    }
}

/// Runs the part of pipeline `def` that feeds `req.node` and returns the
/// first `req.limit` records it sends on the chosen output. `${...}`
/// references take their values from `ctx` like in a run.
///
/// # Errors
/// [`Error::InvalidDefinition`] when the definition has problems, is not a
/// pipeline, has no node `req.node`, or the port choice doesn't fit the node.
/// Nodes failing while running are not errors: see [`Preview::failure`].
pub async fn preview(
    registry: &Registry,
    def: &Definition,
    ctx: &RunContext,
    req: &PreviewRequest,
    cancel: &CancellationToken,
) -> Result<Preview> {
    let ready = crate::prepare(registry, def, ctx)?;
    let Definition::Pipeline(p) = &ready.def else {
        return Err(problem(
            "Only pipelines can be previewed. A workflow has no records to show.",
            "preview of a workflow",
        ));
    };
    let target = p.nodes.iter().find(|n| n.id == req.node).ok_or_else(|| {
        problem(
            &format!(
                "There is no node \"{}\".{}",
                req.node,
                suggest::hint(&req.node, p.nodes.iter().map(|n| n.id.as_str()))
            ),
            &format!("unknown node `{}`", req.node),
        )
    })?;
    let link = tap_link(registry, target, req)?;
    let (trimmed, kept) = upstream_of(p, &req.node);
    let mut nodes = Vec::with_capacity(kept.len() + 1);
    for (i, n) in kept.iter().enumerate() {
        let copies: std::result::Result<Vec<_>, _> = (0..n.copies.max(1))
            .map(|_| registry.build_node(&n.id, &n.node_type, &n.config))
            .collect();
        nodes.push(
            copies.map_err(|d| Error::from(d.under(&KeyPath::root().key("nodes").index(i))))?,
        );
    }
    let stop = cancel.child_token();
    let collected = Arc::new(Mutex::new(Collected::default()));
    nodes.push(vec![Box::new(Tap {
        limit: req.limit,
        into: Arc::clone(&collected),
        stop: stop.clone(),
    }) as Box<dyn Node>]);
    let mut run = trimmed;
    run.links.push(link);
    let result = Arc::default();
    let env = Arc::new(pipeline::NodeEnv::new(
        Arc::new(registry.clone()),
        Arc::new(ctx.clone()),
        stop.clone(),
    ));
    let mut steps = pipeline::execute_built(
        &run,
        nodes,
        &result,
        &ready.vars,
        &env,
        &crate::observe::Quiet,
        None,
    )
    .await?;
    steps.pop(); // the tap
    for e in steps.iter_mut().filter_map(|s| s.error.as_mut()) {
        ready.hide_diagnostic(e);
    }
    let collected = std::mem::take(&mut *collected.lock().unwrap_or_else(PoisonError::into_inner));
    Ok(Preview {
        batches: collected.batches,
        complete: collected.complete,
        steps,
        cancelled: cancel.is_cancelled(),
    })
}

/// The link from the previewed node to the tap, after checking the port
/// choice against the node's outputs.
fn tap_link(registry: &Registry, target: &smeltd_spec::Node, req: &PreviewRequest) -> Result<Link> {
    let id = &target.id;
    let outputs = registry
        .node_outputs(&target.node_type, &target.config)
        .unwrap_or_default();
    let fail = |summary: String, detail: &str| Err(problem(&summary, detail));
    match (req.errors, req.port.as_deref()) {
        (true, Some(_)) => fail(
            "Pick a port or the rejected records, not both.".into(),
            "error output has no port",
        )?,
        (false, None) if !outputs.is_empty() => fail(
            format!(
                "Node \"{id}\" has several outputs. Pick one with --port: \"{}\".",
                outputs.join("\", \"")
            ),
            "port required",
        )?,
        (false, Some(port)) if !outputs.iter().any(|o| o == port) => fail(
            if outputs.is_empty() {
                format!("Node \"{id}\" has a single output. Remove --port.")
            } else {
                format!(
                    "Node \"{id}\" has no output \"{port}\".{}",
                    suggest::hint(port, outputs.iter().map(String::as_str))
                )
            },
            &format!("unknown port `{port}`"),
        )?,
        _ => {}
    }
    Ok(Link {
        from: id.clone(),
        to: TAP_ID.into(),
        port: req.port.clone(),
        input: None,
        kind: if req.errors {
            LinkKind::Error
        } else {
            LinkKind::Main
        },
    })
}

/// `p` cut down to node `id` and every node it reads from, plus the tap
/// node at the end. Returns the cut pipeline and its nodes without the tap.
fn upstream_of(p: &Pipeline, id: &str) -> (Pipeline, Vec<smeltd_spec::Node>) {
    let mut keep = BTreeSet::from([id]);
    let mut grew = true;
    while grew {
        grew = false;
        for l in &p.links {
            if keep.contains(l.to.as_str()) && keep.insert(l.from.as_str()) {
                grew = true;
            }
        }
    }
    let kept: Vec<_> = p
        .nodes
        .iter()
        .filter(|n| keep.contains(n.id.as_str()))
        .cloned()
        .collect();
    let mut nodes = kept.clone();
    nodes.push(smeltd_spec::Node {
        id: TAP_ID.into(),
        node_type: "preview".into(),
        copies: 1,
        movement: Movement::default(),
        partition_by: Vec::new(),
        config: std::collections::BTreeMap::new(),
    });
    let links = p
        .links
        .iter()
        .filter(|l| keep.contains(l.from.as_str()) && keep.contains(l.to.as_str()))
        .cloned()
        .collect();
    let cut = Pipeline {
        nodes,
        links,
        ..p.clone()
    };
    (cut, kept)
}

/// A preview problem as a definition error.
fn problem(summary: &str, detail: &str) -> Error {
    Error::from(Diagnostic::error(summary).with_detail(detail))
}

/// What the tap gathered.
#[derive(Debug, Default)]
struct Collected {
    /// Records, `limit` at most.
    batches: Vec<RecordBatch>,
    /// The input ended before `limit`.
    complete: bool,
}

/// Collecting node at the end of a preview.
struct Tap {
    /// Records still wanted.
    limit: usize,
    /// Where the records go.
    into: Arc<Mutex<Collected>>,
    /// Stops the preview's nodes once `limit` records are in.
    stop: CancellationToken,
}

impl Node for Tap {
    /// Keeps batches (sliced to fit `limit`, which shares the columns) until
    /// it has enough, then stops every node of the preview.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let mut left = self.limit;
            let mut batches = Vec::new();
            let mut complete = false;
            while left > 0 {
                let Some(batch) = io.input.recv().await else {
                    complete = true;
                    break;
                };
                let take = left.min(batch.num_rows());
                left -= take;
                batches.push(batch.slice(0, take));
            }
            *self.into.lock().unwrap_or_else(PoisonError::into_inner) =
                Collected { batches, complete };
            if !complete {
                self.stop.cancel();
            }
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests;
