//! Execution engine, shared by the CLI (`smeltd run`) and the server
//! (`POST /api/v1/runs`) so both paths always produce identical results.
//!
//! Module layout: [`registry`] lists the node and task types and their configs,
//! [`nodes`] and [`tasks`] hold the built-in types, [`pipeline`] runs
//! pipelines, [`report`] defines the run outcome types, and this file holds the
//! entry point.

pub mod nodes;
pub mod pipeline;
pub mod registry;
pub mod report;
pub mod tasks;
pub mod types;

use std::time::Instant;

use smeltd_core::{Diagnostic, Error, Result};
use smeltd_spec::Definition;
use tokio_util::sync::CancellationToken;

pub use registry::{NodeSpec, Registry, TaskSpec};
pub use report::{RunReport, RunStatus, StepReport, StepStatus};

/// Runs a definition to completion with the built-in step types.
///
/// # Errors
/// See [`run_with`].
pub async fn run(def: &Definition) -> Result<RunReport> {
    run_with(&Registry::builtin(), def, &CancellationToken::new()).await
}

/// Runs a definition and returns what every step did. Cancelling `cancel`
/// stops every step; the report then says `cancelled`.
///
/// A step that fails while running doesn't make this an error: the report has
/// status `failed` and the step's problem.
///
/// # Errors
/// [`Error::InvalidDefinition`] if the definition has problems or no steps,
/// and [`Error::NotImplemented`] for workflows, which can't run yet.
pub async fn run_with(
    registry: &Registry,
    def: &Definition,
    cancel: &CancellationToken,
) -> Result<RunReport> {
    let mut problems = def.diagnose();
    if !problems.has_errors() {
        problems.extend(registry.check_steps(def));
    }
    problems.into_result()?;
    let (kind, steps) = (def.kind(), def.step_count());
    if steps == 0 {
        let what = if kind == "pipeline" { "nodes" } else { "tasks" };
        return Err(Error::from(
            Diagnostic::error(format!(
                "There is nothing to run. Add at least one step under \"{what}\"."
            ))
            .with_detail("definition has no steps"),
        ));
    }
    let Definition::Pipeline(p) = def else {
        return Err(Error::NotImplemented("running workflows"));
    };
    tracing::info!(name = def.name(), kind, steps, "run started");
    let started = Instant::now();
    let steps = pipeline::execute(registry, p, cancel).await?;
    let report = RunReport {
        name: def.name().to_owned(),
        kind,
        status: RunReport::status_of(&steps),
        duration_ms: u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
        steps,
    };
    tracing::info!(
        name = def.name(),
        status = ?report.status,
        duration_ms = report.duration_ms,
        "run finished"
    );
    Ok(report)
}

#[cfg(test)]
mod tests;
