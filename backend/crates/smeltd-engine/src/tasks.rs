//! Built-in workflow task types.

mod database;
mod files_exist;
mod mail;
mod run_pipeline;
mod run_workflow;
mod set_variables;
mod shell;
mod simple_evaluation;
mod sql;
#[cfg(test)]
pub(crate) mod testing;
mod wait_for;

use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::Diagnostic;

pub use database::{
    CheckConnections, CheckConnectionsConfig, EvaluateRecordsNumber, EvaluateRecordsNumberConfig,
    TableExists, TableExistsConfig,
};
pub use files_exist::{FileExists, FileExistsConfig, FilesExist, FilesExistConfig};
pub use mail::{Mail, MailConfig, Security, SmtpServer, send_mail};
pub use run_pipeline::{RunPipeline, RunPipelineConfig};
pub use run_workflow::{RunWorkflow, RunWorkflowConfig};
pub use set_variables::{SetVariables, SetVariablesConfig, Variable};
pub use shell::{Shell, ShellConfig};
pub use simple_evaluation::{SimpleEvaluation, SimpleEvaluationConfig};
pub use sql::{Sql, SqlConfig};
pub use wait_for::{WaitFor, WaitForConfig};

use crate::registry::{Category, Registry, TaskSpec};
use crate::workflow::{Task, TaskContext, TaskFuture, TaskResult};

/// `start`: where a workflow begins. Hands on what the workflow was given
/// (a workflow run by `run_workflow` gets the caller's previous result).
pub struct Start;

/// `success`: marks a branch as finished well. Hands the previous result on,
/// so a child workflow ending here still returns its records.
pub struct Success;

/// Config of tasks that take no settings.
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct NoConfig {}

impl TaskSpec for Start {
    const TYPE: &'static str = "start";
    const CATEGORY: Category = Category::General;
    const ICON: &'static str = "play";
    type Config = NoConfig;
    const DESCRIPTION: &'static str = "Where a workflow begins. Hands on what the workflow was given (a workflow run by `run_workflow` gets the caller's previous result).";
    const EXAMPLE: &'static str = r#"- id: start
  type: start
"#;

    /// Nothing to set up.
    fn build(_: NoConfig) -> Result<Box<dyn Task>, Diagnostic> {
        Ok(Box::new(PassOn))
    }
}

impl TaskSpec for Success {
    const TYPE: &'static str = "success";
    const CATEGORY: Category = Category::General;
    const ICON: &'static str = "circle-check";
    type Config = NoConfig;
    const DESCRIPTION: &'static str = "Marks a branch as finished well. Hands the previous result on, so a child workflow ending here still returns its records.";
    const EXAMPLE: &'static str = r#"- id: done
  type: success
"#;

    /// Nothing to set up.
    fn build(_: NoConfig) -> Result<Box<dyn Task>, Diagnostic> {
        Ok(Box::new(PassOn))
    }
}

/// `dummy`: does nothing and hands the previous result on, e.g. to join
/// branches or hold a place while designing.
pub struct Dummy;

/// Runnable form of tasks that only hand the previous result on
/// ([`Start`], [`Success`], [`Dummy`]).
struct PassOn;

impl Task for PassOn {
    /// Succeeds at once, handing the previous result on.
    fn run(&self, cx: TaskContext) -> TaskFuture {
        Box::pin(async move { Ok(handed_on(&cx)) })
    }
}

impl TaskSpec for Dummy {
    const TYPE: &'static str = "dummy";
    const CATEGORY: Category = Category::General;
    const ICON: &'static str = "circle-dashed";
    type Config = NoConfig;
    const DESCRIPTION: &'static str = "Does nothing and hands the previous result on, e.g. to join branches or hold a place while designing.";
    const EXAMPLE: &'static str = r#"- id: join
  type: dummy
"#;

    /// Nothing to set up.
    fn build(_: NoConfig) -> Result<Box<dyn Task>, Diagnostic> {
        Ok(Box::new(PassOn))
    }
}

/// Bytes read from a file at a time by [`read_bytes`].
const READ_CHUNK: usize = 64 * 1024;

/// The whole content of `place` (`file` is the name as written), read
/// through the same storage layer as the file nodes. For small files
/// tasks need whole: scripts, mail attachments. `.gz` files are
/// decompressed unless `raw`.
///
/// # Errors
/// The file is missing, a folder, unreadable, or broken compressed data.
async fn read_bytes(
    file: &str,
    place: &crate::vfs::Place,
    raw: bool,
) -> Result<Vec<u8>, Diagnostic> {
    use crate::nodes::file_read;
    let mut chunks = if raw {
        file_read::open_raw(file, place, READ_CHUNK).await?
    } else {
        file_read::open(file, place, READ_CHUNK).await?
    };
    let mut bytes = Vec::new();
    while let Some(b) = chunks.next().await? {
        bytes.extend_from_slice(&b.to_bytes());
    }
    Ok(bytes)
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
    const CATEGORY: Category = Category::General;
    const ICON: &'static str = "octagon-x";
    type Config = AbortConfig;
    const DESCRIPTION: &'static str = "Stops the whole workflow as failed.";
    const EXAMPLE: &'static str = r#"- id: stop
  type: abort
  message: The input file is missing.
"#;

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
        .register_task::<CheckConnections>()
        .register_task::<Dummy>()
        .register_task::<EvaluateRecordsNumber>()
        .register_task::<FileExists>()
        .register_task::<FilesExist>()
        .register_task::<Mail>()
        .register_task::<RunPipeline>()
        .register_task::<RunWorkflow>()
        .register_task::<SetVariables>()
        .register_task::<Shell>()
        .register_task::<SimpleEvaluation>()
        .register_task::<Sql>()
        .register_task::<Start>()
        .register_task::<Success>()
        .register_task::<TableExists>()
        .register_task::<WaitFor>();
}
