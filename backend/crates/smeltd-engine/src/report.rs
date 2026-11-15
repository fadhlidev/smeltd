//! Run outcome types returned by the engine and serialised by the API and CLI.

use serde::Serialize;

/// Final state of a run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum RunStatus {
    /// Every step finished without error.
    Succeeded,
    /// At least one step failed and no error link handled it.
    Failed,
}

/// Summary of one run. This is the JSON body of `POST /api/v1/runs` and the
/// output of `smeltd run`.
#[derive(Debug, Clone, Serialize)]
pub struct RunReport {
    /// Name of the definition that ran.
    pub name: String,
    /// `"pipeline"` or `"workflow"`.
    pub kind: &'static str,
    /// Final state.
    pub status: RunStatus,
    /// Number of nodes or tasks in the definition.
    pub steps: usize,
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Wire shape consumed by Studio. Changing it is a breaking API change.
    #[test]
    fn serialises_to_stable_json() {
        let report = RunReport {
            name: "demo".into(),
            kind: "pipeline",
            status: RunStatus::Failed,
            steps: 3,
        };
        assert_eq!(
            serde_json::to_value(&report).expect("serialise"),
            serde_json::json!({ "name": "demo", "kind": "pipeline", "status": "failed", "steps": 3 })
        );
        assert_eq!(
            serde_json::to_string(&RunStatus::Succeeded).expect("serialise"),
            "\"succeeded\""
        );
    }
}
