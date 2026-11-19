//! Built-in workflow task types.

mod run_pipeline;
mod set_variables;

use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::Diagnostic;

pub use run_pipeline::{RunPipeline, RunPipelineConfig};
pub use set_variables::{SetVariables, SetVariablesConfig, Variable};

use crate::registry::{Registry, TaskSpec};
use crate::workflow::{Task, TaskContext, TaskFuture, TaskResult};

/// `start`: where a workflow begins. Does nothing itself.
pub struct Start;

/// `success`: marks a branch as finished well. Does nothing itself.
pub struct Success;

/// Config of tasks that take no settings.
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct NoConfig {}

/// Runnable form of tasks that only succeed ([`Start`], [`Success`]).
struct Nothing;

impl Task for Nothing {
    /// Succeeds at once with an empty result.
    fn run(&self, _: TaskContext) -> TaskFuture {
        Box::pin(async { Ok(TaskResult::default()) })
    }
}

impl TaskSpec for Start {
    const TYPE: &'static str = "start";
    type Config = NoConfig;

    /// Nothing to set up.
    fn build(_: NoConfig) -> Result<Box<dyn Task>, Diagnostic> {
        Ok(Box::new(Nothing))
    }
}

impl TaskSpec for Success {
    const TYPE: &'static str = "success";
    type Config = NoConfig;

    /// Nothing to set up.
    fn build(_: NoConfig) -> Result<Box<dyn Task>, Diagnostic> {
        Ok(Box::new(Nothing))
    }
}

/// `dummy`: does nothing and hands the previous result on, e.g. to join
/// branches or hold a place while designing.
pub struct Dummy;

/// Runnable [`Dummy`].
struct PassOn;

impl Task for PassOn {
    /// Succeeds at once, handing the previous result on.
    fn run(&self, cx: TaskContext) -> TaskFuture {
        Box::pin(async move { Ok(handed_on(&cx)) })
    }
}

impl TaskSpec for Dummy {
    const TYPE: &'static str = "dummy";
    type Config = NoConfig;

    /// Nothing to set up.
    fn build(_: NoConfig) -> Result<Box<dyn Task>, Diagnostic> {
        Ok(Box::new(PassOn))
    }
}

/// The previous task's records and files, as the result of a task that only
/// passes them on (with `for_each_record`, just the one record). Counters
/// stay zero: the task read and wrote nothing itself.
fn handed_on(cx: &TaskContext) -> TaskResult {
    TaskResult {
        records: cx
            .record
            .clone()
            .map_or_else(|| cx.previous.records.clone(), |r| vec![r]),
        files: cx.previous.files.clone(),
        ..TaskResult::default()
    }
}

/// `abort`: stops the whole workflow as failed.
pub struct Abort;

/// Config of [`Abort`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct AbortConfig {
    /// Why the workflow stopped, shown in the run report.
    #[serde(default)]
    pub message: Option<String>,
}

/// Runnable [`Abort`]: fails with its message and stops the workflow.
struct Aborting(String);

impl Task for Aborting {
    /// Fails with the configured message.
    fn run(&self, _: TaskContext) -> TaskFuture {
        let message = self.0.clone();
        Box::pin(async move { Err(Diagnostic::error(message).with_detail("workflow aborted")) })
    }

    /// An abort ends the workflow; no edge is followed.
    fn aborts(&self) -> bool {
        true
    }
}

impl TaskSpec for Abort {
    const TYPE: &'static str = "abort";
    type Config = AbortConfig;

    /// Keeps the message, with a default when none is given.
    fn build(c: AbortConfig) -> Result<Box<dyn Task>, Diagnostic> {
        let message = c
            .message
            .unwrap_or_else(|| "The workflow was stopped by this task.".to_owned());
        Ok(Box::new(Aborting(message)))
    }
}

/// Adds every built-in task type to `r`.
pub(crate) fn register(r: &mut Registry) {
    r.register_task::<Abort>()
        .register_task::<Dummy>()
        .register_task::<RunPipeline>()
        .register_task::<SetVariables>()
        .register_task::<Start>()
        .register_task::<Success>();
}
