//! JSON bodies between the server and its workers, shared by both sides
//! (`smeltd serve` and `smeltd serve --worker` are the same binary).

use serde::{Deserialize, Serialize};
use smeltd_engine::RunReport;
use utoipa::ToSchema;

use crate::runs::RunMeta;

/// What a worker says about itself when it joins.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct Registration {
    /// Name shown in Studio, e.g. the host name.
    pub name: String,
    /// Labels it has; it takes runs whose labels are all among these.
    #[serde(default)]
    pub labels: Vec<String>,
    /// Smeltd version it runs.
    #[serde(default)]
    pub version: String,
    /// Runs it takes at the same time.
    #[serde(default)]
    pub slots: usize,
}

/// The server's answer to a [`Registration`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct Registered {
    /// Id to use in every later call; a new one on every registration.
    pub worker_id: String,
    /// How often to send a heartbeat, in milliseconds.
    pub heartbeat_ms: u64,
}

/// A run handed to a worker.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct Job {
    /// Run id the server gave it; also the worker's `${run.id}`.
    pub run_id: String,
    /// The definition's YAML as it was when the run started.
    pub src: String,
    /// What the run was asked with: file, environment, values, timeout.
    pub meta: RunMeta,
}

/// The answer to a heartbeat.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct Beat {
    /// Runs of this worker that were cancelled and should stop.
    pub cancel: Vec<String>,
}

/// The answer to sent events.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct Relayed {
    /// The run was cancelled and should stop.
    pub cancel: bool,
}

/// How a run on a worker ended: its report, or why it couldn't run.
#[derive(Debug, Clone, Default, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct Finish {
    /// What every step did.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub report: Option<RunReport>,
    /// Why the run couldn't run at all (e.g. the definition doesn't check
    /// out with the worker's secrets); used when `report` is absent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

impl Finish {
    /// The outcome as the run registry keeps it; neither field is an error.
    pub fn outcome(self) -> Result<RunReport, String> {
        match (self.report, self.error) {
            (Some(r), _) => Ok(r),
            (None, Some(e)) => Err(e),
            (None, None) => Err("The worker sent neither a report nor an error.".into()),
        }
    }
}

/// A worker as listed by `GET /workers`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct WorkerView {
    /// Worker id.
    pub id: String,
    /// Name it gave.
    pub name: String,
    /// Labels it has.
    pub labels: Vec<String>,
    /// Smeltd version it runs.
    pub version: String,
    /// Runs it takes at the same time.
    pub slots: usize,
    /// When it joined, RFC 3339 UTC.
    pub registered_at: String,
    /// Its last call, RFC 3339 UTC.
    pub last_seen_at: String,
    /// Ids of the runs it is running now.
    pub running: Vec<String>,
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A report wins; else the error; else a plain problem.
    #[test]
    fn finish_outcome() {
        let report = RunReport {
            run_id: "r".into(),
            name: "n".into(),
            kind: "pipeline",
            status: smeltd_engine::RunStatus::Succeeded,
            duration_ms: 1,
            steps: Vec::new(),
        };
        let with = Finish {
            report: Some(report),
            error: Some("x".into()),
        };
        assert_eq!(with.outcome().expect("report").run_id, "r");
        let err = Finish {
            report: None,
            error: Some("boom".into()),
        };
        assert_eq!(err.outcome().expect_err("error"), "boom");
        let none = Finish::default().outcome().expect_err("none");
        assert!(none.contains("neither"), "{none}");
    }

    /// Optional registration fields default; unknown ones are refused.
    #[test]
    fn registration_defaults() {
        let r: Registration = serde_json::from_str(r#"{"name":"w"}"#).expect("read");
        assert_eq!(
            r,
            Registration {
                name: "w".into(),
                ..Registration::default()
            }
        );
        assert!(serde_json::from_str::<Registration>(r#"{"name":"w","x":1}"#).is_err());
    }
}
