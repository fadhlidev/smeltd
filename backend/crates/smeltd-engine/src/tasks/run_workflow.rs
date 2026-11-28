//! `run_workflow`: runs a workflow file as one task of this workflow.
//!
//! ```yaml
//! - id: nightly
//!   type: run_workflow
//!   workflow: load/nightly.workflow.yaml
//!   params: { REGION: eu }
//! ```
//!
//! The child runs with the same engine, run id, values and secrets, plus
//! `params:` (fixed, or `{ field: name }` per record); values
//! set in it stay set for the rest of the run. Its start task receives this
//! task's previous result (or the one record, with `for_each_record`), and
//! what its branches end with becomes this task's result. The child fails
//! the task when it fails, with its first problem; an `abort` in the child
//! stops only the child. A workflow that would run itself, directly or
//! through other workflows, fails instead of looping forever.

use std::sync::Arc;

use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::Diagnostic;
use smeltd_spec::Definition;

use super::run_pipeline::input;
use crate::child::params::{self, Params};
use crate::child::{Child, Kind, first_problem};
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
    /// Values for the workflow's parameters: fixed values, or `{ field: name }`
    /// to take a field of the record with `for_each_record`.
    #[serde(default)]
    pub params: Params,
}

/// Runnable [`RunWorkflow`].
struct Running {
    /// The `workflow` value as written, for messages.
    file: Arc<str>,
    /// Values for the workflow's parameters.
    params: Arc<Params>,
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
  params:
    REGION: eu
"#;

    /// Keeps the file name; the file is read when the task runs, so edits
    /// made between runs are picked up.
    fn build(c: RunWorkflowConfig) -> Result<Box<dyn Task>, Diagnostic> {
        params::check(&c.params)?;
        Ok(Box::new(Running {
            file: c.workflow.into(),
            params: Arc::new(c.params),
        }))
    }
}

impl Task for Running {
    /// Loads the workflow, runs it with this run's values and the previous
    /// result, and fails with its first problem if it failed. What its
    /// branches end with becomes the result.
    fn run(&self, cx: TaskContext) -> TaskFuture {
        let file = Arc::clone(&self.file);
        let params = Arc::clone(&self.params);
        Box::pin(async move {
            let values = params::resolve(&params, cx.record.as_ref().map(|r| (r, 0)))?;
            let child = Child::load(&cx.registry, &cx.run, &file, Kind::Workflow, "run_workflow")?;
            let (ctx, ready) = child.prepare(&cx.registry, values)?;
            let Definition::Workflow(w) = &ready.def else {
                unreachable!("checked by Child::load")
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
            .map_err(|e| {
                let (summary, detail) = first_problem(&e);
                Diagnostic::error(format!("Workflow \"{file}\" can't run: {summary}"))
                    .with_detail(detail)
            })?;
            cx.children.add(steps.clone());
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
