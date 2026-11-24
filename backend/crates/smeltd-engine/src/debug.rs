//! Breakpoints: pause a pipeline run when a node is about to send records
//! that match a condition, show those records, and go on when told to.
//!
//! A [`Debugger`] is built for one run from its [`Breakpoint`]s (at most
//! one per node). Every copy of a node with a breakpoint checks each batch
//! it sends; when some records match, the node waits before sending until
//! [`Debugger::resume`] is called or the run is cancelled. One node pauses
//! at a time, so the paused records are never mixed up. Nodes without a
//! breakpoint pay nothing, and a run without a debugger pays one branch per
//! batch.
//!
//! ```yaml
//! breakpoints:
//!   - step: adults
//!     condition: { field: age, op: gt, value: 100 }
//! ```

use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_select::filter::filter_record_batch;
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, Diagnostics, Error, KeyPath, Result};
use smeltd_spec::{Definition, suggest};
use tokio::sync::{Mutex, watch};

use crate::Ready;
use crate::condition::{Condition, Matcher, Rule};

/// Pause the run when the node `step` is about to send records matching
/// `condition`.
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Breakpoint {
    /// Id of the pipeline node to watch.
    pub step: String,
    /// Test each record the node sends; one match pauses the run.
    pub condition: Condition,
}

/// Where a run is paused and the records that made it stop.
#[derive(Debug, Clone)]
pub struct Pause {
    /// Node that paused.
    pub step: String,
    /// Output port it was sending on, `None` for its single output.
    pub port: Option<String>,
    /// The records of the batch that matched the condition.
    pub records: RecordBatch,
}

/// What a paused run is waiting on, shared by the nodes of one run and
/// whoever controls it (the API).
#[derive(Debug)]
pub struct Debugger {
    /// Compiled conditions by node id, with where each sits in the request.
    points: Vec<(String, Rule, KeyPath)>,
    /// Held by the node that is paused, so pauses come one at a time.
    turn: Mutex<()>,
    /// The current pause; `None` while the run goes.
    state: watch::Sender<Option<Arc<Pause>>>,
}

impl Ready {
    /// Checks `points` against this run's pipeline and compiles their
    /// conditions.
    ///
    /// # Errors
    /// [`Error::InvalidDefinition`] when the run is a workflow, a step
    /// doesn't exist, a step has two breakpoints, or a condition is
    /// malformed; paths start at `breakpoints`.
    pub fn debugger(&self, points: &[Breakpoint]) -> Result<Debugger> {
        let Definition::Pipeline(p) = &self.0.def else {
            return Err(Error::from(
                Diagnostic::error("Breakpoints work on pipelines only.")
                    .with_detail("the definition is a workflow")
                    .at_path(KeyPath::root().key("breakpoints")),
            ));
        };
        let ids = || p.nodes.iter().map(|n| n.id.as_str());
        let mut problems = Diagnostics::new();
        let mut compiled: Vec<(String, Rule, KeyPath)> = Vec::with_capacity(points.len());
        for (i, b) in points.iter().enumerate() {
            let at = KeyPath::root().key("breakpoints").index(i);
            if !ids().any(|id| id == b.step) {
                problems.push(
                    Diagnostic::error(format!(
                        "There is no node \"{}\" to put a breakpoint on.{}",
                        b.step,
                        suggest::hint(&b.step, ids())
                    ))
                    .at_path(at.clone().key("step")),
                );
                continue;
            }
            if compiled.iter().any(|(s, _, _)| *s == b.step) {
                problems.push(
                    Diagnostic::error(format!(
                        "Node \"{}\" has more than one breakpoint; combine them with `any`.",
                        b.step
                    ))
                    .at_path(at.clone().key("step")),
                );
                continue;
            }
            let at = at.key("condition");
            match b.condition.compile() {
                Ok(rule) => compiled.push((b.step.clone(), rule, at)),
                Err(d) => problems.push(d.under(&at)),
            }
        }
        if problems.is_empty() {
            Ok(Debugger::new(compiled))
        } else {
            Err(Error::InvalidDefinition(problems))
        }
    }
}

impl Debugger {
    /// A debugger over already compiled conditions.
    fn new(points: Vec<(String, Rule, KeyPath)>) -> Self {
        Self {
            points,
            turn: Mutex::new(()),
            state: watch::Sender::new(None),
        }
    }

    /// The watchpoint for one copy of node `step`, if it has a breakpoint.
    pub(crate) fn watchpoint(self: &Arc<Self>, step: &str) -> Option<Watchpoint> {
        let i = self.points.iter().position(|(s, _, _)| s == step)?;
        Some(Watchpoint {
            point: i,
            matcher: None,
            debugger: Arc::clone(self),
            step: step.into(),
        })
    }

    /// The current pause, if the run is paused.
    pub fn paused(&self) -> Option<Arc<Pause>> {
        self.state.borrow().clone()
    }

    /// Follows pauses: the receiver sees every pause and every resume.
    pub fn subscribe(&self) -> watch::Receiver<Option<Arc<Pause>>> {
        self.state.subscribe()
    }

    /// Lets the paused node send its batch and go on. Returns whether the
    /// run was paused.
    pub fn resume(&self) -> bool {
        self.state.send_if_modified(|s| s.take().is_some())
    }

    /// Pauses with `pause` until [`Debugger::resume`]. Dropping the future
    /// (the run was cancelled) ends the pause too.
    async fn hold(&self, pause: Pause) {
        let _turn = self.turn.lock().await;
        let mut rx = self.state.subscribe();
        self.state.send_replace(Some(Arc::new(pause)));
        let _clear = Clear(&self.state);
        tracing::info!("run paused at a breakpoint");
        // The sender lives in `self`, so the channel can't close here.
        let _ = rx.wait_for(Option::is_none).await;
        tracing::info!("run resumed");
    }
}

/// Ends the pause when the paused node stops waiting for any reason.
struct Clear<'a>(&'a watch::Sender<Option<Arc<Pause>>>);

impl Drop for Clear<'_> {
    /// Clears the pause unless a resume already did.
    fn drop(&mut self) {
        self.0.send_if_modified(|s| s.take().is_some());
    }
}

/// A breakpoint as one node copy checks it, kept by its [`Output`].
///
/// [`Output`]: crate::pipeline::Output
pub(crate) struct Watchpoint {
    /// Index of the breakpoint in [`Debugger::points`].
    point: usize,
    /// The condition bound to the fields seen last; rebound when they change.
    matcher: Option<Matcher>,
    /// Where to pause.
    debugger: Arc<Debugger>,
    /// Node id, for the pause.
    step: Arc<str>,
}

impl Watchpoint {
    /// Pauses when records of `batch`, about to go out on `port`, match.
    /// Returns `false` when the condition can't be checked on these fields
    /// (a field it names is missing): the breakpoint then turns itself off
    /// with a warning instead of failing the run.
    pub(crate) async fn check(&mut self, port: Option<&str>, batch: &RecordBatch) -> bool {
        let mask = match self.mask(batch) {
            Ok(m) => m,
            Err(d) => return off(&d),
        };
        let hits = mask.true_count();
        if hits == 0 {
            return true;
        }
        let records = if hits == batch.num_rows() {
            batch.clone()
        } else {
            match filter_record_batch(batch, &mask) {
                Ok(b) => b,
                Err(e) => {
                    return off(
                        &Diagnostic::error("The breakpoint could not pick the records.")
                            .with_detail(e.to_string()),
                    );
                }
            }
        };
        let pause = Pause {
            step: self.step.to_string(),
            port: port.map(Into::into),
            records,
        };
        self.debugger.hold(pause).await;
        true
    }
}

impl Watchpoint {
    /// Rows of `batch` matching the condition; binds it on the first batch
    /// and again only when the fields change.
    fn mask(&mut self, batch: &RecordBatch) -> Result<arrow_array::BooleanArray, Diagnostic> {
        let schema = batch.schema_ref();
        if !self.matcher.as_ref().is_some_and(|m| m.fits(schema)) {
            let (_, rule, at) = &self.debugger.points[self.point];
            self.matcher = Some(rule.bind(schema).map_err(|d| d.under(at))?);
        }
        self.matcher.as_ref().expect("bound just above").mask(batch)
    }
}

/// Warns that a breakpoint turned itself off because of `d`; always `false`.
fn off(d: &Diagnostic) -> bool {
    let problem = d.summary.as_str();
    let cause = d.detail.as_deref().unwrap_or("");
    tracing::warn!(problem, cause, "breakpoint turned off");
    false
}

#[cfg(test)]
mod tests;
