//! Execution engine, shared by the CLI (`smeltd run`) and the server
//! (`POST /api/v1/runs`) so both paths always produce identical results.
//!
//! Module layout: [`registry`] lists the node and task types and their configs,
//! [`report`] defines the run outcome types, and this file holds the entry point.
//! Pipeline and workflow executors land as their own modules in Phase 1.

pub mod registry;
pub mod report;

use smeltd_core::{Diagnostic, Error, Result};
use smeltd_spec::Definition;

pub use registry::{NodeSpec, Registry, TaskSpec};
pub use report::{RunReport, RunStatus};

/// Executes a definition and returns a summary report.
///
/// Phase 0 only validates the graph and counts steps. Real executors come in Phase 1.
///
/// # Errors
/// [`Error::InvalidDefinition`] if the definition fails validation or has no steps.
pub async fn run(def: &Definition) -> Result<RunReport> {
    def.validate()?;
    let (kind, steps) = (def.kind(), def.step_count());
    tracing::info!(name = def.name(), kind, steps, "run requested");
    if steps == 0 {
        let what = if kind == "pipeline" { "nodes" } else { "tasks" };
        return Err(Error::from(
            Diagnostic::error(format!(
                "There is nothing to run. Add at least one step under \"{what}\"."
            ))
            .with_detail("definition has no steps"),
        ));
    }
    Ok(RunReport {
        name: def.name().to_owned(),
        kind,
        status: RunStatus::Succeeded,
        steps,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Builds a pipeline document with the given `nodes:` block.
    fn pipeline(nodes: &str) -> String {
        format!("apiVersion: smeltd/v1\nkind: Pipeline\nname: p\nnodes: {nodes}\n")
    }

    /// Parses YAML without validation, so tests can hand invalid graphs to `run`.
    fn raw(src: &str) -> Definition {
        Definition::parse(src).expect("fixture parses")
    }

    /// A valid pipeline succeeds and reports its step count.
    #[tokio::test]
    async fn runs_pipeline() {
        let def = raw(&pipeline("[{ id: a, type: t }, { id: b, type: t }]"));
        let report = run(&def).await.expect("run");
        assert_eq!(report.name, "p");
        assert_eq!(report.kind, "pipeline");
        assert_eq!(report.status, RunStatus::Succeeded);
        assert_eq!(report.steps, 2);
    }

    /// Workflows go through the same entry point.
    #[tokio::test]
    async fn runs_workflow() {
        let def = raw(
            "apiVersion: smeltd/v1\nkind: Workflow\nname: w\ntasks: [{ id: s, type: start }]\n",
        );
        let report = run(&def).await.expect("run");
        assert_eq!((report.kind, report.steps), ("workflow", 1));
    }

    /// A definition with zero steps can't run.
    #[tokio::test]
    async fn rejects_empty_definition() {
        let err = run(&raw(&pipeline("[]"))).await.expect_err("empty");
        assert!(
            err.to_string().starts_with("There is nothing to run"),
            "{err}"
        );
    }

    /// `run` validates even if the caller skipped `from_yaml`.
    #[tokio::test]
    async fn validates_before_running() {
        let def = raw(&pipeline("[{ id: a, type: t }, { id: a, type: t }]"));
        assert!(matches!(run(&def).await, Err(Error::InvalidDefinition(_))));
    }
}
