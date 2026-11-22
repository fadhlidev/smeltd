//! `run_workflow`: runs a workflow file as one task of this workflow.
//!
//! ```yaml
//! - id: nightly
//!   type: run_workflow
//!   workflow: load/nightly.workflow.yaml
//! ```
//!
//! The child runs with the same engine, run id, values and secrets; values
//! set in it stay set for the rest of the run. Its start task receives this
//! task's previous result (or the one record, with `for_each_record`), and
//! what its branches end with becomes this task's result. The child fails
//! the task when it fails, with its first problem; an `abort` in the child
//! stops only the child. A workflow that would run itself, directly or
//! through other workflows, fails instead of looping forever.

use std::path::Path;
use std::sync::Arc;

use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, Error};
use smeltd_spec::Definition;

use super::run_pipeline::{first_problem, input};
use crate::registry::{Category, TaskSpec};
use crate::report::{RunStatus, StepReport};
use crate::workflow::{Task, TaskContext, TaskFuture, TaskResult};

/// `run_workflow`: runs a workflow file.
pub struct RunWorkflow;

/// Config of [`RunWorkflow`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct RunWorkflowConfig {
    /// Workflow file, relative to this workflow file.
    pub workflow: String,
}

/// Runnable [`RunWorkflow`].
struct Running {
    /// The `workflow` value as written, for messages.
    file: Arc<str>,
}

impl TaskSpec for RunWorkflow {
    const TYPE: &'static str = "run_workflow";
    const CATEGORY: Category = Category::General;
    const ICON: &'static str = "workflow";
    type Config = RunWorkflowConfig;
    const DESCRIPTION: &'static str = "Runs a workflow file as one task of this workflow.";
    const EXAMPLE: &'static str = r#"- id: nightly
  type: run_workflow
  workflow: load/nightly.workflow.yaml
"#;

    /// Keeps the file name; the file is read when the task runs, so edits
    /// made between runs are picked up.
    fn build(c: RunWorkflowConfig) -> Result<Box<dyn Task>, Diagnostic> {
        Ok(Box::new(Running {
            file: c.workflow.into(),
        }))
    }
}

impl Task for Running {
    /// Loads the workflow, runs it with this run's values and the previous
    /// result, and fails with its first problem if it failed. What its
    /// branches end with becomes the result.
    fn run(&self, cx: TaskContext) -> TaskFuture {
        let file = Arc::clone(&self.file);
        Box::pin(async move {
            let path = cx.run.locate(&file)?;
            let src = std::fs::read_to_string(&path).map_err(|e| {
                Diagnostic::error(format!("Can't read the workflow file \"{file}\": {e}"))
                    .with_detail(format!("{}: {e}", path.display()))
            })?;
            // Canonical so `a/../x` and `x` are the same file; read above,
            // so it exists.
            let key = path.canonicalize().unwrap_or_else(|_| path.clone());
            if cx.run.is_running_workflow(&key) {
                return Err(Diagnostic::error(format!(
                    "\"{file}\" runs itself, directly or through other workflows. Remove the loop."
                ))
                .with_detail(format!("{} is already running", key.display())));
            }
            let cant_run = |e: Error| {
                let (summary, detail) = first_problem(&e);
                Diagnostic::error(format!("Workflow \"{file}\" can't run: {summary}"))
                    .with_detail(detail)
            };
            let def = cx.registry.load(&src).map_err(cant_run)?;
            if !matches!(def, Definition::Workflow(_)) {
                return Err(Diagnostic::error(format!(
                    "\"{file}\" is a pipeline; run_workflow only runs workflows."
                ))
                .with_detail("run_workflow target is not a workflow"));
            }
            let dir = path.parent().unwrap_or(Path::new("")).to_path_buf();
            let ctx = (*cx.run)
                .clone()
                .with_definition_dir(dir)
                .running_workflow(key);
            let ready = crate::prepare(&cx.registry, &def, &ctx).map_err(cant_run)?;
            let Definition::Workflow(w) = &ready.def else {
                unreachable!("checked above")
            };
            let (steps, status, ended) = Box::pin(crate::workflow::execute(
                &cx.registry,
                w,
                &ctx,
                &cx.cancel,
                &ready,
                input(&cx),
                &crate::observe::Quiet,
            ))
            .await
            .map_err(cant_run)?;
            outcome(&file, status, &steps, ended)
        })
    }
}

/// The task's result: what the child ended with plus its summed counters,
/// or a failure with the child's first problem.
fn outcome(
    file: &str,
    status: RunStatus,
    steps: &[StepReport],
    ended: TaskResult,
) -> Result<TaskResult, Diagnostic> {
    match status {
        RunStatus::Succeeded => {}
        RunStatus::Cancelled => {
            return Err(Diagnostic::error(format!(
                "Workflow \"{file}\" was cancelled."
            )));
        }
        RunStatus::TimedOut => {
            return Err(Diagnostic::error(format!(
                "Workflow \"{file}\" ran out of time."
            )));
        }
        RunStatus::Failed => {
            let first = steps.iter().find_map(|s| s.error.as_ref());
            let summary = first.map_or("a task failed", |e| e.summary.as_str());
            let mut d = Diagnostic::error(format!("Workflow \"{file}\" failed: {summary}"));
            d.detail = first.and_then(|e| e.detail.clone());
            return Err(d);
        }
    }
    let sum = |n: fn(&StepReport) -> u64| steps.iter().map(n).sum();
    Ok(TaskResult {
        records_in: sum(|s| s.records_in),
        records_out: sum(|s| s.records_out),
        records_error: sum(|s| s.records_error),
        ..ended
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A failed child without any task problem still says it failed.
    #[test]
    fn failed_without_a_problem() {
        let e =
            outcome("c.yaml", RunStatus::Failed, &[], TaskResult::default()).expect_err("failed");
        assert_eq!(e.summary, "Workflow \"c.yaml\" failed: a task failed");
        let e = outcome("c.yaml", RunStatus::Cancelled, &[], TaskResult::default())
            .expect_err("cancelled");
        assert_eq!(e.summary, "Workflow \"c.yaml\" was cancelled.");
        let e = outcome("c.yaml", RunStatus::TimedOut, &[], TaskResult::default())
            .expect_err("timed out");
        assert_eq!(e.summary, "Workflow \"c.yaml\" ran out of time.");
    }
}
