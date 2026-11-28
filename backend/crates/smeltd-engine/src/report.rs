//! Run outcome types returned by the engine and serialised by the API and CLI.

use std::time::Duration;

use serde::{Deserialize, Serialize};
use smeltd_core::Diagnostic;
use utoipa::ToSchema;

/// Final state of a run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum RunStatus {
    /// Every step finished without error.
    Succeeded,
    /// At least one step failed and no error link handled it.
    Failed,
    /// Stopped on request before it finished.
    Cancelled,
    /// Stopped because it took longer than its run-wide `timeout`.
    TimedOut,
}

/// Final state of one step.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum StepStatus {
    /// Ran to the end.
    Succeeded,
    /// Stopped with an error (see [`StepReport::error`]).
    Failed,
    /// Stopped because the run was cancelled or another step failed.
    Cancelled,
    /// Not run: no edge led to this workflow task.
    Skipped,
}

impl RunStatus {
    /// Same word as in the report JSON, for log fields.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Succeeded => "succeeded",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
            Self::TimedOut => "timed_out",
        }
    }
}

impl StepStatus {
    /// Same word as in the report JSON, for log fields.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Succeeded => "succeeded",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
            Self::Skipped => "skipped",
        }
    }
}

/// What one node or task did.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct StepReport {
    /// Step id from the file.
    pub id: String,
    /// Step type from the file.
    #[serde(rename = "type")]
    pub step_type: String,
    /// Final state.
    pub status: StepStatus,
    /// Records received.
    pub records_in: u64,
    /// Records sent.
    pub records_out: u64,
    /// Records rejected down an error link.
    pub records_error: u64,
    /// Records handled per second of the step's wall time: the busier of
    /// records in and records out + error (so sources and end nodes both
    /// show a rate), one decimal. 0 when the step took no measurable time.
    pub records_per_sec: f64,
    /// Wall time from start to end of the step (all runs, for tasks).
    pub duration_ms: u64,
    /// Workflow tasks only: how many times the task ran (loops and
    /// `for_each_record` count every run; 0 when skipped).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub runs: Option<u32>,
    /// Why the step failed, worded for the user.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<Diagnostic>,
    /// Workflow tasks with `retry` only: the failed tries that were tried
    /// again, oldest first, at most [`RETRIES_KEPT`] (the latest ones).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub retries: Vec<Retried>,
    /// Steps that run another definition (`run_pipeline`, `sub_pipeline`,
    /// executors, ...): the steps of that definition, in its file order.
    /// When it ran several times, each child step adds up all its runs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(no_recursion)]
    pub children: Option<Vec<StepReport>>,
}

impl StepStatus {
    /// Rank used to keep the worst state over several runs of one step.
    fn rank(self) -> u8 {
        match self {
            Self::Skipped => 0,
            Self::Succeeded => 1,
            Self::Cancelled => 2,
            Self::Failed => 3,
        }
    }
}

impl StepReport {
    /// Adds another run of the same step: counters and time add up, the
    /// worse state wins with its problem (the first one on a tie), and
    /// children merge by id.
    pub fn absorb(&mut self, other: Self) {
        self.records_in += other.records_in;
        self.records_out += other.records_out;
        self.records_error += other.records_error;
        self.duration_ms = self.duration_ms.saturating_add(other.duration_ms);
        self.records_per_sec = throughput(
            self.records_in,
            self.records_out,
            self.records_error,
            Duration::from_millis(self.duration_ms),
        );
        self.runs = match (self.runs, other.runs) {
            (None, None) => None,
            (a, b) => Some(a.unwrap_or(1).saturating_add(b.unwrap_or(1))),
        };
        if other.status.rank() > self.status.rank() {
            self.status = other.status;
            self.error = other.error;
        } else if self.error.is_none() {
            self.error = other.error;
        }
        self.retries.extend(other.retries);
        let extra = self.retries.len().saturating_sub(RETRIES_KEPT);
        self.retries.drain(..extra);
        if let Some(more) = other.children {
            merge_steps(self.children.get_or_insert_with(Vec::new), more);
        }
    }
}

/// Merges `more` into `into` by step id, keeping `into`'s order and adding
/// steps it lacks at the end.
fn merge_steps(into: &mut Vec<StepReport>, more: Vec<StepReport>) {
    for step in more {
        match into.iter_mut().find(|s| s.id == step.id) {
            Some(s) => s.absorb(step),
            None => into.push(step),
        }
    }
}

/// Collects the step reports of the definitions one step runs, from any
/// number of runs (copies, records, groups), merged by step id. Shared by
/// the step and whatever runs the children.
#[derive(Debug, Default)]
pub struct Children(std::sync::Mutex<Option<Vec<StepReport>>>);

impl Children {
    /// Adds the steps of one child run.
    pub fn add(&self, steps: Vec<StepReport>) {
        let mut all = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        merge_steps(all.get_or_insert_with(Vec::new), steps);
    }

    /// What was added so far; `None` when no child ran.
    pub fn take(&self) -> Option<Vec<StepReport>> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
    }

    /// A copy of what was added so far, for live reports.
    pub fn snapshot(&self) -> Option<Vec<StepReport>> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }
}

/// Most [`StepReport::retries`] kept per step, so a task retried on every
/// one of many records doesn't grow the report without bound.
pub const RETRIES_KEPT: usize = 50;

/// One failed try of a workflow task that was tried again.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct Retried {
    /// Which try of its firing (or record) it was, from 1.
    pub attempt: u32,
    /// How long the try ran.
    pub duration_ms: u64,
    /// Wait before the next try.
    pub wait_ms: u64,
    /// Why it failed, secret values hidden.
    pub error: Diagnostic,
}

/// [`StepReport::records_per_sec`] from a step's counters and wall time.
pub fn throughput(records_in: u64, records_out: u64, records_error: u64, took: Duration) -> f64 {
    let secs = took.as_secs_f64();
    if secs == 0.0 {
        return 0.0;
    }
    #[allow(clippy::cast_precision_loss)] // Counts beyond 2^53 lose only digits nobody reads.
    let records = records_in.max(records_out.saturating_add(records_error)) as f64;
    (records / secs * 10.0).round() / 10.0
}

/// Summary of one run. This is the JSON body of `POST /api/v1/runs` and the
/// output of `smeltd run`.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct RunReport {
    /// Unique id of the run (`${run.id}`).
    pub run_id: String,
    /// Name of the definition that ran.
    pub name: String,
    /// `"pipeline"` or `"workflow"`.
    pub kind: &'static str,
    /// Final state.
    pub status: RunStatus,
    /// Wall time of the whole run.
    pub duration_ms: u64,
    /// One entry per node or task, in file order.
    pub steps: Vec<StepReport>,
}

/// A [`RunReport`] as read back (e.g. from a remote worker). Serde's
/// derive can't borrow `kind: &'static str` from owned input, so it is
/// read as a [`Kind`] first (a derived impl would demand `'de: 'static`).
#[derive(Deserialize)]
struct ReportWire {
    /// See [`RunReport::run_id`].
    run_id: String,
    /// See [`RunReport::name`].
    name: String,
    /// See [`RunReport::kind`].
    kind: Kind,
    /// See [`RunReport::status`].
    status: RunStatus,
    /// See [`RunReport::duration_ms`].
    duration_ms: u64,
    /// See [`RunReport::steps`].
    steps: Vec<StepReport>,
}

/// The two kinds of definition.
#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum Kind {
    /// `"pipeline"`.
    Pipeline,
    /// `"workflow"`.
    Workflow,
}

impl<'de> Deserialize<'de> for RunReport {
    /// Reads the JSON [`RunReport`] writes.
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        ReportWire::deserialize(d).map(Self::from)
    }
}

impl From<ReportWire> for RunReport {
    /// Same report, `kind` as its static word.
    fn from(w: ReportWire) -> Self {
        Self {
            run_id: w.run_id,
            name: w.name,
            kind: match w.kind {
                Kind::Pipeline => "pipeline",
                Kind::Workflow => "workflow",
            },
            status: w.status,
            duration_ms: w.duration_ms,
            steps: w.steps,
        }
    }
}

impl RunReport {
    /// The run's status from its steps: any failure fails the run, otherwise
    /// any cancellation cancels it.
    pub fn status_of(steps: &[StepReport]) -> RunStatus {
        let any = |s| steps.iter().any(|r| r.status == s);
        if any(StepStatus::Failed) {
            RunStatus::Failed
        } else if any(StepStatus::Cancelled) {
            RunStatus::Cancelled
        } else {
            RunStatus::Succeeded
        }
    }

    /// The first failed step's error, for one-line summaries.
    pub fn first_error(&self) -> Option<&Diagnostic> {
        self.steps.iter().find_map(|s| s.error.as_ref())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Step with the given status and no records.
    fn step(id: &str, status: StepStatus) -> StepReport {
        StepReport {
            id: id.into(),
            step_type: "t".into(),
            status,
            records_in: 0,
            records_out: 2,
            records_error: 1,
            records_per_sec: 2500.5,
            duration_ms: 1,
            runs: None,
            error: (status == StepStatus::Failed).then(|| Diagnostic::error("boom")),
            retries: Vec::new(),
            children: None,
        }
    }

    /// A report reads back from its JSON, retries and errors included;
    /// an unknown kind is refused.
    #[test]
    fn deserialises_what_it_writes() {
        let mut failed = step("a", StepStatus::Failed);
        failed.runs = Some(2);
        failed.children = Some(vec![step("c", StepStatus::Succeeded)]);
        failed.retries = vec![Retried {
            attempt: 1,
            duration_ms: 4,
            wait_ms: 5,
            error: Diagnostic::error("first"),
        }];
        for kind in ["pipeline", "workflow"] {
            let report = RunReport {
                run_id: "r1".into(),
                name: "demo".into(),
                kind,
                status: RunStatus::TimedOut,
                duration_ms: 3,
                steps: vec![failed.clone(), step("b", StepStatus::Skipped)],
            };
            let json = serde_json::to_value(&report).expect("write");
            let back: RunReport = serde_json::from_value(json.clone()).expect("read");
            assert_eq!(back.kind, kind);
            assert_eq!(serde_json::to_value(&back).expect("again"), json);
        }
        let bad = serde_json::json!({
            "run_id": "r", "name": "n", "kind": "job", "status": "failed",
            "duration_ms": 0, "steps": []
        });
        let e = serde_json::from_value::<RunReport>(bad).expect_err("kind");
        assert!(e.to_string().contains("job"), "{e}");
    }

    /// Wire shape consumed by Studio. Changing it is a breaking API change.
    #[test]
    fn serialises_to_stable_json() {
        let report = RunReport {
            run_id: "r1".into(),
            name: "demo".into(),
            kind: "pipeline",
            status: RunStatus::Failed,
            duration_ms: 3,
            steps: vec![step("a", StepStatus::Failed)],
        };
        assert_eq!(
            serde_json::to_value(&report).expect("serialise"),
            serde_json::json!({
                "run_id": "r1", "name": "demo", "kind": "pipeline", "status": "failed", "duration_ms": 3,
                "steps": [{
                    "id": "a", "type": "t", "status": "failed", "records_in": 0,
                    "records_out": 2, "records_error": 1, "records_per_sec": 2500.5,
                    "duration_ms": 1,
                    "error": { "severity": "error", "summary": "boom" }
                }]
            })
        );
        assert_eq!(
            serde_json::to_string(&RunStatus::Cancelled).expect("serialise"),
            "\"cancelled\""
        );
        assert_eq!(
            serde_json::to_string(&RunStatus::TimedOut).expect("serialise"),
            format!("\"{}\"", RunStatus::TimedOut.as_str())
        );
        assert_eq!(
            report.first_error().map(|d| d.summary.as_str()),
            Some("boom")
        );
    }

    /// Rate uses the busier side of the node and the exact wall time.
    #[test]
    #[allow(clippy::float_cmp)] // Rounded to one decimal, so exact.
    fn rate_per_second() {
        assert_eq!(throughput(1000, 0, 0, Duration::from_millis(500)), 2000.0);
        assert_eq!(throughput(10, 7, 2, Duration::from_secs(1)), 10.0);
        assert_eq!(throughput(0, 30, 3, Duration::from_secs(2)), 16.5);
        assert_eq!(throughput(3, 0, 0, Duration::from_micros(1500)), 2000.0);
        assert_eq!(throughput(1, 0, 0, Duration::from_secs(3)), 0.3);
        assert_eq!(throughput(5, 5, 0, Duration::ZERO), 0.0);
        assert_eq!(throughput(0, 0, 0, Duration::from_secs(1)), 0.0);
    }

    /// Log words match the JSON words.
    #[test]
    fn status_words_match_json() {
        use StepStatus as S;
        for s in [S::Succeeded, S::Failed, S::Cancelled, S::Skipped] {
            assert_eq!(serde_json::to_value(s).expect("json"), s.as_str());
        }
        for s in [
            RunStatus::Succeeded,
            RunStatus::Failed,
            RunStatus::Cancelled,
        ] {
            assert_eq!(serde_json::to_value(s).expect("json"), s.as_str());
        }
    }

    /// Failure beats cancellation, which beats success.
    #[test]
    fn status_follows_steps() {
        use StepStatus as S;
        let of = |ss: &[S]| {
            let steps: Vec<_> = ss.iter().map(|s| step("x", *s)).collect();
            RunReport::status_of(&steps)
        };
        assert_eq!(of(&[S::Succeeded, S::Skipped]), RunStatus::Succeeded);
        assert_eq!(of(&[S::Succeeded, S::Cancelled]), RunStatus::Cancelled);
        assert_eq!(of(&[S::Cancelled, S::Failed]), RunStatus::Failed);
        assert_eq!(of(&[]), RunStatus::Succeeded);
    }

    /// Absorbing adds counters and time, keeps the worse state with its
    /// problem, counts runs and merges children by id.
    #[test]
    fn absorb_adds_up_runs() {
        let mut a = step("a", StepStatus::Succeeded);
        a.runs = Some(1);
        a.children = Some(vec![step("x", StepStatus::Succeeded)]);
        let mut b = step("a", StepStatus::Failed);
        b.runs = Some(1);
        b.children = Some(vec![
            step("x", StepStatus::Cancelled),
            step("y", StepStatus::Succeeded),
        ]);
        a.absorb(b);
        assert_eq!((a.records_out, a.records_error, a.duration_ms), (4, 2, 2));
        assert_eq!(a.records_per_sec, 3000.0);
        assert_eq!(a.runs, Some(2));
        assert_eq!(a.status, StepStatus::Failed);
        assert_eq!(a.error.as_ref().map(|d| d.summary.as_str()), Some("boom"));
        let kids = a.children.as_ref().expect("children");
        assert_eq!(kids.len(), 2);
        assert_eq!(
            (kids[0].status, kids[0].runs),
            (StepStatus::Cancelled, None)
        );
        assert_eq!(kids[1].id, "y");

        // A better later run keeps the earlier problem; runs keep counting.
        let mut f = step("f", StepStatus::Failed);
        f.runs = Some(2);
        f.absorb(step("f", StepStatus::Succeeded));
        assert_eq!((f.status, f.runs), (StepStatus::Failed, Some(3)));
        let mut s = step("s", StepStatus::Succeeded);
        s.absorb(step("s", StepStatus::Failed));
        assert!(s.error.is_some());
        let mut ok = step("o", StepStatus::Succeeded);
        let mut retried = step("o", StepStatus::Succeeded);
        retried.retries = vec![
            Retried {
                attempt: 1,
                duration_ms: 0,
                wait_ms: 0,
                error: Diagnostic::error("r"),
            };
            RETRIES_KEPT + 3
        ];
        ok.absorb(retried);
        assert_eq!(ok.retries.len(), RETRIES_KEPT);
    }

    /// Children collect runs merged by id; empty until something is added.
    #[test]
    fn children_collect_runs() {
        let c = Children::default();
        assert!(c.snapshot().is_none());
        c.add(vec![step("a", StepStatus::Succeeded)]);
        c.add(vec![
            step("a", StepStatus::Succeeded),
            step("b", StepStatus::Succeeded),
        ]);
        let snap = c.snapshot().expect("snapshot");
        assert_eq!(snap.len(), 2);
        assert_eq!(snap[0].records_out, 4);
        assert_eq!(c.take().map(|v| v.len()), Some(2));
        assert!(c.take().is_none());
    }
}
