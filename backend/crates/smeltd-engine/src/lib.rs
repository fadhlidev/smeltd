//! Execution engine, shared by the CLI (`smeltd run`) and the server
//! (`POST /api/v1/runs`) so both paths always produce identical results.
//!
//! Module layout: [`condition`] evaluates record conditions, [`debug`] pauses runs at breakpoints, [`registry`] lists the node and task types and their configs,
//! [`nodes`] and [`tasks`] hold the built-in types, [`pipeline`] runs
//! pipelines, [`preview`] shows the records one node sends, [`report`] defines the run outcome types, [`script`] runs user scripts, [`vars`] gives
//! `${...}` references their values, [`vfs`] reaches local and remote files, and this file holds the entry point.

pub mod bundle;
pub mod checkpoint;
mod child;
pub mod condition;
pub mod connections;
pub mod datafusion_exec;
mod deadline;
pub mod debug;
pub mod dialect;
pub mod nodes;
pub mod observe;
pub mod pipeline;
pub mod plugins;
pub mod preview;
pub mod registry;
pub mod report;
pub mod result;
pub mod script;
pub mod secrets;
pub mod tasks;
pub mod types;
pub mod vars;
pub mod vfs;
pub mod workflow;

use std::sync::Arc;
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
/// report then says `cancelled`. A run-wide timeout (the context's, else the
/// definition's `timeout:`) stops it the same way; the report then says
/// `timed_out`.
///
/// Pipelines run as a graph of nodes (see [`pipeline`]); workflows run their
/// tasks along edges (see [`workflow`]).
///
/// A step that fails while running doesn't make this an error: the report has
/// status `failed` and the step's problem.
///
/// # Errors
/// [`Error::InvalidDefinition`] if the definition has problems or no steps, a
/// parameter or reference has no fitting value, or an expanded config doesn't
/// fit.
pub async fn run_with(
    registry: &Registry,
    def: &Definition,
    ctx: &RunContext,
    cancel: &CancellationToken,
) -> Result<RunReport> {
    let ready = Ready::new(registry, def, ctx)?;
    ready.run(registry, ctx, cancel).await
}

/// A definition checked and expanded for one run, not started yet. Callers
/// that answer before the run ends (the API) build it first, so a bad file
/// or a missing parameter is reported right away instead of as a failed run.
pub struct Ready(vars::Prepared);

impl Ready {
    /// Checks `def` and fills in its `${...}` references from `ctx`.
    ///
    /// # Errors
    /// [`Error::InvalidDefinition`] as described on [`run_with`].
    pub fn new(registry: &Registry, def: &Definition, ctx: &RunContext) -> Result<Self> {
        prepare(registry, def, ctx).map(Self)
    }

    /// Name of the definition, as it will appear in the report.
    pub fn name(&self) -> &str {
        self.0.def.name()
    }

    /// `"pipeline"` or `"workflow"`.
    pub fn kind(&self) -> &'static str {
        self.0.def.kind()
    }

    /// Runs the prepared definition; `ctx` must be the one it was prepared
    /// with. See [`run_with`] for what the report holds.
    ///
    /// # Errors
    /// [`Error::InvalidDefinition`] if a step can't be built.
    pub async fn run(
        &self,
        registry: &Registry,
        ctx: &RunContext,
        cancel: &CancellationToken,
    ) -> Result<RunReport> {
        self.run_observed(registry, ctx, cancel, &observe::Quiet)
            .await
    }

    /// [`Ready::run`] telling `obs` about every step of the run as it
    /// goes (not the steps of child pipelines or workflows).
    ///
    /// # Errors
    /// As [`Ready::run`].
    pub async fn run_observed(
        &self,
        registry: &Registry,
        ctx: &RunContext,
        cancel: &CancellationToken,
        obs: &dyn observe::Observer,
    ) -> Result<RunReport> {
        self.run_debugged(registry, ctx, cancel, obs, None).await
    }

    /// [`Ready::run_observed`] pausing at the breakpoints of `debug` (see
    /// [`debug::Debugger`], built with [`Ready::debugger`]).
    ///
    /// # Errors
    /// As [`Ready::run`].
    pub async fn run_debugged(
        &self,
        registry: &Registry,
        ctx: &RunContext,
        cancel: &CancellationToken,
        obs: &dyn observe::Observer,
        debug: Option<&Arc<debug::Debugger>>,
    ) -> Result<RunReport> {
        let ready = &self.0;
        let obs = &observe::Masked { inner: obs, ready };
        let def = &ready.def;
        let kind = def.kind();
        let deadline = deadline::Deadline::start(ctx.timeout().or_else(|| def.timeout()), cancel);
        let span = tracing::info_span!("run", run_id = %ctx.run_id, name = def.name(), kind);
        async {
            tracing::info!(steps = def.step_count(), "run started");
            let started = Instant::now();
            let (steps, status) = match def {
                Definition::Pipeline(p) => {
                    let result = Arc::default();
                    let env = Arc::new(pipeline::NodeEnv::new(
                        Arc::new(registry.clone()),
                        Arc::new(ctx.clone()),
                        deadline.token.clone(),
                    ));
                    let steps = run_pipeline(p, ready, &result, &env, obs, debug).await?;
                    let status = RunReport::status_of(&steps);
                    (steps, status)
                }
                Definition::Workflow(w) => {
                    let (steps, status, _) = workflow::execute(
                        registry,
                        w,
                        ctx,
                        &deadline.token,
                        ready,
                        Arc::default(),
                        obs,
                    )
                    .await?;
                    (steps, status)
                }
            };
            let status = deadline.settle(status, cancel);
            let report = RunReport {
                run_id: ctx.run_id.clone(),
                name: def.name().to_owned(),
                kind,
                status,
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
}

/// Checks `def`, fills in its `${...}` references from `ctx` and checks the
/// expanded configs; secret values are hidden from every problem.
///
/// # Errors
/// [`Error::InvalidDefinition`] as described on [`run_with`].
pub(crate) fn prepare(
    registry: &Registry,
    def: &Definition,
    ctx: &RunContext,
) -> Result<vars::Prepared> {
    def.diagnose().into_result()?;
    let ready = vars::prepare(def, ctx).map_err(Error::InvalidDefinition)?;
    let mut checked = registry.check_steps(&ready.def);
    ready.hide(&mut checked);
    checked.into_result()?;
    if ready.def.step_count() == 0 {
        let what = if ready.def.kind() == "pipeline" {
            "nodes"
        } else {
            "tasks"
        };
        return Err(Error::from(
            Diagnostic::error(format!(
                "There is nothing to run. Add at least one step under \"{what}\"."
            ))
            .with_detail("definition has no steps"),
        ));
    }
    Ok(ready)
}

/// Runs a prepared pipeline with `result` as its result side in `env` and
/// logs every node; problems have secret values hidden. With `debug`, nodes
/// pause at its breakpoints. Also used by steps that run child pipelines
/// (no breakpoints).
///
/// # Errors
/// [`Error::InvalidDefinition`] if a node can't be built.
pub(crate) async fn run_pipeline(
    p: &smeltd_spec::Pipeline,
    ready: &vars::Prepared,
    result: &Arc<result::ResultIo>,
    env: &Arc<pipeline::NodeEnv>,
    obs: &dyn observe::Observer,
    debug: Option<&Arc<debug::Debugger>>,
) -> Result<Vec<StepReport>> {
    let mut steps = pipeline::execute(p, result, &ready.vars, env, obs, debug).await?;
    for e in steps.iter_mut().filter_map(|s| s.error.as_mut()) {
        ready.hide_diagnostic(e);
    }
    steps.iter().for_each(log_step);
    Ok(steps)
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
mod examples_tests;
#[cfg(test)]
mod observe_tests;
#[cfg(test)]
mod test_log;
#[cfg(test)]
mod tests;
#[cfg(test)]
mod timeout_tests;
