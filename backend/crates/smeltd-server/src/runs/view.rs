//! JSON shapes of a run for `GET /runs` and `GET /runs/{id}`.

use serde::Serialize;
use smeltd_engine::{RunReport, StepReport};

use super::registry::{Run, RunState};

/// A run as listed: where it is and how long it took.
#[derive(Debug, Serialize)]
pub struct Summary {
    /// Run id.
    pub run_id: String,
    /// Name of the definition.
    pub name: String,
    /// `"pipeline"` or `"workflow"`.
    pub kind: &'static str,
    /// `running`, `cancelling` (stop asked, steps still ending),
    /// `succeeded`, `failed`, `cancelled`, or `error` (the engine couldn't
    /// run it; see `error`).
    pub status: &'static str,
    /// Start time, RFC 3339 UTC.
    pub started_at: String,
    /// End time, RFC 3339 UTC; absent while running.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub finished_at: Option<String>,
    /// Wall time of the run; absent while running.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<u64>,
}

/// A run with what every step did.
#[derive(Debug, Serialize)]
pub struct Detail {
    /// Same fields as in the list.
    #[serde(flatten)]
    pub summary: Summary,
    /// One entry per node or task once finished; empty while running.
    pub steps: Vec<StepReport>,
    /// Why the run failed or couldn't run, worded for the user.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// `run` as listed.
pub fn summary(run: &Run) -> Summary {
    let state = run.current();
    let (status, finished_at, duration_ms) = match &state {
        RunState::Running if run.cancel.is_cancelled() => ("cancelling", None, None),
        RunState::Running => ("running", None, None),
        RunState::Done(o) => {
            let (status, took) = match &o.report {
                Ok(r) => (r.status.as_str(), Some(r.duration_ms)),
                Err(_) => ("error", None),
            };
            (status, Some(o.finished_at.clone()), took)
        }
    };
    Summary {
        run_id: run.id.clone(),
        name: run.name.clone(),
        kind: run.kind,
        status,
        started_at: run.started_at.clone(),
        finished_at,
        duration_ms,
    }
}

/// `run` with its steps and problem.
pub fn detail(run: &Run) -> Detail {
    let (steps, error) = match run.current() {
        RunState::Running => (Vec::new(), None),
        RunState::Done(o) => match &o.report {
            Ok(r) => (r.steps.clone(), first_error(r)),
            Err(e) => (Vec::new(), Some(e.clone())),
        },
    };
    Detail {
        summary: summary(run),
        steps,
        error,
    }
}

/// The first failed step's problem as one line.
fn first_error(r: &RunReport) -> Option<String> {
    r.first_error().map(|d| d.summary.clone())
}
