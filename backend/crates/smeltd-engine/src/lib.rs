//! Execution engine, shared by the CLI (`smeltd run`) and the server
//! (`POST /api/v1/runs`) so both paths always produce identical results.
//!
//! Module layout: [`registry`] lists the node and task types and their configs,
//! [`nodes`] and [`tasks`] hold the built-in types, [`pipeline`] runs
//! pipelines, [`report`] defines the run outcome types, [`vars`] gives
//! `${...}` references their values, and this file holds the entry point.

pub mod nodes;
pub mod pipeline;
pub mod registry;
pub mod report;
pub mod secrets;
pub mod tasks;
pub mod types;
pub mod vars;

use std::time::Instant;

use smeltd_core::{Diagnostic, Error, Result};
use smeltd_spec::Definition;
use tokio_util::sync::CancellationToken;
use tracing::Instrument;

pub use registry::{NodeSpec, Registry, TaskSpec};
pub use report::{RunReport, RunStatus, StepReport, StepStatus};
pub use vars::RunContext;

/// Runs a definition to completion with the built-in step types and a fresh
/// [`RunContext`].
///
/// # Errors
/// See [`run_with`].
pub async fn run(def: &Definition) -> Result<RunReport> {
    run_with(
        &Registry::builtin(),
        def,
        &RunContext::new(),
        &CancellationToken::new(),
    )
    .await
}

/// Runs a definition and returns what every step did. `${...}` references in
/// step configs take their values from `ctx` (see [`vars`]); configs are
/// checked again once expanded. Cancelling `cancel` stops every step; the
/// report then says `cancelled`.
///
/// A step that fails while running doesn't make this an error: the report has
/// status `failed` and the step's problem.
///
/// # Errors
/// [`Error::InvalidDefinition`] if the definition has problems or no steps, a
/// parameter or reference has no fitting value, or an expanded config doesn't
/// fit; [`Error::NotImplemented`] for workflows, which can't run yet.
pub async fn run_with(
    registry: &Registry,
    def: &Definition,
    ctx: &RunContext,
    cancel: &CancellationToken,
) -> Result<RunReport> {
    def.diagnose().into_result()?;
    let ready = vars::prepare(def, ctx).map_err(Error::InvalidDefinition)?;
    let def = &ready.def;
    let mut checked = registry.check_steps(def);
    ready.hide(&mut checked);
    checked.into_result()?;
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
    let span = tracing::info_span!("run", run_id = %ctx.run_id, name = def.name(), kind);
    async {
        tracing::info!(steps, "run started");
        let started = Instant::now();
        let mut steps = pipeline::execute(registry, p, cancel).await?;
        for e in steps.iter_mut().filter_map(|s| s.error.as_mut()) {
            ready.hide_diagnostic(e);
        }
        steps.iter().for_each(log_step);
        let report = RunReport {
            run_id: ctx.run_id.clone(),
            name: def.name().to_owned(),
            kind,
            status: RunReport::status_of(&steps),
            duration_ms: u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
            steps,
        };
        tracing::info!(
            status = report.status.as_str(),
            duration_ms = report.duration_ms,
            "run finished"
        );
        Ok(report)
    }
    .instrument(span)
    .await
}

/// Logs what one step did: `info` when it succeeded or was skipped, `warn`
/// when cancelled, `error` with its (already masked) problem when it failed.
fn log_step(s: &StepReport) {
    macro_rules! finished {
        ($level:ident $(, $extra:tt)*) => {
            tracing::$level!(
                step = %s.id,
                r#type = %s.step_type,
                status = s.status.as_str(),
                records_in = s.records_in,
                records_out = s.records_out,
                records_error = s.records_error,
                records_per_sec = s.records_per_sec,
                duration_ms = s.duration_ms,
                $($extra,)*
                "node finished"
            )
        };
    }
    match (&s.status, &s.error) {
        (StepStatus::Failed, Some(e)) => {
            let problem = e.summary.as_str();
            let cause = e.detail.as_deref().unwrap_or("");
            finished!(error, problem, cause);
        }
        (StepStatus::Failed | StepStatus::Cancelled, _) => finished!(warn),
        _ => finished!(info),
    }
}

#[cfg(test)]
mod test_log;
#[cfg(test)]
mod tests;
