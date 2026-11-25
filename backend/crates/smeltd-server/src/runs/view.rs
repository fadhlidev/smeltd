//! JSON shapes of a run for `GET /runs` and `GET /runs/{id}`.

use serde::{Deserialize, Serialize};
use smeltd_engine::{RunReport, StepReport};

use utoipa::ToSchema;

use super::pause::Paused;
use super::registry::{Run, RunState};
use super::request::RunMeta;
use smeltd_spec::timing::Span;
use std::collections::BTreeMap;

/// A run as listed: where it is and how long it took. Also read back from
/// the run history.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct Summary {
    /// Run id.
    pub run_id: String,
    /// Name of the definition.
    pub name: String,
    /// `"pipeline"` or `"workflow"`.
    pub kind: String,
    /// `queued` (waiting for a free slot), `running`, `paused` (held at a
    /// breakpoint), `cancelling` (stop asked, steps still ending),
    /// `succeeded`, `failed`, `cancelled`, or `error` (the engine couldn't
    /// run it; see `error`).
    pub status: String,
    /// Time the run was accepted, RFC 3339 UTC.
    pub started_at: String,
    /// How long it waited for a free slot; absent while queued and when
    /// it never waited.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub queued_ms: Option<u64>,
    /// End time, RFC 3339 UTC; absent while running.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finished_at: Option<String>,
    /// Wall time of the run; absent while running.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<u64>,
    /// Project file it ran; absent for an inline definition.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    /// Schedule that started it; absent for runs started by hand.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schedule: Option<String>,
    /// Worker that took it; absent for runs on the server itself.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worker: Option<String>,
}

/// What a run was asked with beyond what [`Summary`] shows (`path` and
/// `schedule` sit there, so the list can show and filter by them).
#[derive(Debug, Clone, Default, PartialEq, Serialize, ToSchema)]
pub struct Asked {
    /// Environment it ran with.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub env: Option<String>,
    /// Values given for `${NAME}`, as sent.
    #[schema(value_type = Object)]
    pub params: BTreeMap<String, serde_json::Value>,
    /// Run-wide timeout it was given.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<String>, example = "5m")]
    pub timeout: Option<Span>,
    /// Run this one started again, when it is a rerun.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rerun_of: Option<String>,
    /// Labels a worker needed to take it; empty: it ran on the server.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub labels: Vec<String>,
}

impl From<&RunMeta> for Asked {
    /// The part of `meta` the summary doesn't carry.
    fn from(meta: &RunMeta) -> Self {
        Self {
            env: meta.env.clone(),
            params: meta.params.clone(),
            timeout: meta.timeout,
            rerun_of: meta.rerun_of.clone(),
            labels: meta.labels.clone(),
        }
    }
}

/// A run with what every step did.
#[derive(Debug, Serialize, ToSchema)]
pub struct Detail {
    /// Same fields as in the list.
    #[serde(flatten)]
    pub summary: Summary,
    /// What else it was asked with: `env`, `params`, `timeout`.
    #[serde(flatten)]
    pub asked: Asked,
    /// One entry per node or task once finished; empty while running.
    pub steps: Vec<StepReport>,
    /// Why the run failed or couldn't run, worded for the user.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    /// Where it is held while `paused`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub paused: Option<Paused>,
}

/// `run` as listed.
pub fn summary(run: &Run) -> Summary {
    let state = run.current();
    let (status, finished_at, duration_ms) = match &state {
        RunState::Running if run.cancel.is_cancelled() => ("cancelling", None, None),
        RunState::Running if !run.running() => ("queued", None, None),
        RunState::Running if run.paused() => ("paused", None, None),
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
        kind: run.kind.into(),
        status: status.into(),
        started_at: run.started_at.clone(),
        queued_ms: run.waited_ms.get().copied().filter(|ms| *ms > 0),
        finished_at,
        duration_ms,
        path: run.meta.path.clone(),
        schedule: run.meta.schedule.clone(),
        worker: run.worker.get().cloned(),
    }
}

/// `run` with its steps and problem.
pub fn detail(run: &Run) -> Detail {
    let summary = summary(run);
    let paused = if summary.status == "paused" {
        run.live.paused()
    } else {
        None
    };
    let (steps, error) = match run.current() {
        RunState::Running => (Vec::new(), None),
        RunState::Done(o) => match &o.report {
            Ok(r) => (r.steps.clone(), first_error(r)),
            Err(e) => (Vec::new(), Some(e.clone())),
        },
    };
    Detail {
        summary,
        asked: Asked::from(&run.meta),
        steps,
        error,
        paused,
    }
}

/// The first failed step's problem as one line.
fn first_error(r: &RunReport) -> Option<String> {
    r.first_error().map(|d| d.summary.clone())
}
