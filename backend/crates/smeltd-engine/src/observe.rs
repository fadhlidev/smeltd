//! Watching a run while it goes: which step started or finished, and live
//! record counters of pipeline nodes. The API streams these to Studio; the
//! CLI watches nothing.
//!
//! Only the steps of the run itself are watched: a `run_pipeline` or
//! `run_workflow` task shows up as one step, not as the child's steps.

use std::sync::Arc;

use crate::pipeline::Stats;
use crate::report::StepReport;

/// Told about a run's steps as they go. Every method has an empty default,
/// so an observer implements only what it uses. Calls come from the run's
/// own task and must return quickly.
pub trait Observer: Send + Sync {
    /// Step `id` started. Pipeline nodes start together; a workflow task
    /// is told on every firing.
    fn step_started(&self, id: &str) {
        let _ = id;
    }

    /// A step ended: once per node when its last copy ended, once per
    /// workflow task firing with the totals so far. Secret values are
    /// already hidden in its problem.
    fn step_finished(&self, step: &StepReport) {
        let _ = step;
    }

    /// The live counters of every pipeline node, in file order, given once
    /// before the nodes start; read them while the run goes.
    fn counters(&self, nodes: &[(String, Arc<Stats>)]) {
        let _ = nodes;
    }
}

/// Watches nothing.
pub(crate) struct Quiet;

impl Observer for Quiet {}

/// Passes everything on to `inner` with every secret value of the run
/// replaced by `***` in step problems.
pub(crate) struct Masked<'a> {
    /// Who is told.
    pub inner: &'a dyn Observer,
    /// The run's prepared definition, which knows its secret values.
    pub ready: &'a crate::vars::Prepared,
}

impl Observer for Masked<'_> {
    /// Passed on as is.
    fn step_started(&self, id: &str) {
        self.inner.step_started(id);
    }

    /// Passed on with secret values hidden.
    fn step_finished(&self, step: &StepReport) {
        match &step.error {
            None => self.inner.step_finished(step),
            Some(e) => {
                let mut e = e.clone();
                self.ready.hide_diagnostic(&mut e);
                self.inner.step_finished(&StepReport {
                    error: Some(e),
                    ..step.clone()
                });
            }
        }
    }

    /// Passed on as is.
    fn counters(&self, nodes: &[(String, Arc<Stats>)]) {
        self.inner.counters(nodes);
    }
}
