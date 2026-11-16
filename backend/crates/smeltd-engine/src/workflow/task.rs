//! Runtime side of a workflow task: the [`Task`] trait, what a task gets to
//! work with ([`TaskContext`]) and what it hands to the next one ([`TaskResult`]).

use std::future::Future;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::Arc;

use arrow_array::RecordBatch;
use smeltd_core::Diagnostic;
use tokio_util::sync::CancellationToken;

use crate::registry::Registry;
use crate::vars::RunContext;

/// What one run of a task produced. The next task (along the edge that
/// fired) receives it as [`TaskContext::previous`].
#[derive(Debug, Clone, Default)]
pub struct TaskResult {
    /// Records handed to the next task (e.g. for `for_each_record`).
    pub records: Vec<RecordBatch>,
    /// Files the task wrote or found, for the next task to use.
    pub files: Vec<PathBuf>,
    /// Records the task read.
    pub records_in: u64,
    /// Records the task wrote.
    pub records_out: u64,
    /// Records the task rejected.
    pub records_error: u64,
}

/// Everything one run of a task can use.
#[derive(Clone)]
pub struct TaskContext {
    /// Result of the task whose edge started this run (empty for the start
    /// task and after a failure).
    pub previous: Arc<TaskResult>,
    /// With `for_each_record`: the one record this run is for.
    pub record: Option<RecordBatch>,
    /// Step types, for tasks that run other definitions.
    pub registry: Arc<Registry>,
    /// The workflow's run context (values, secrets, folders).
    pub run: Arc<RunContext>,
    /// Cancelled when the run is cancelled or aborted.
    pub cancel: CancellationToken,
}

/// What [`Task::run`] returns: a result, or one problem worded for the user.
pub type TaskFuture = Pin<Box<dyn Future<Output = Result<TaskResult, Diagnostic>> + Send>>;

/// A built, ready-to-run task. Loops and `for_each_record` run the same
/// instance several times, and parallel branches may run it at once, so
/// `run` takes `&self` and returns a future that owns what it needs.
pub trait Task: Send + Sync + 'static {
    /// Runs the task once. Cancellation is handled by the executor.
    fn run(&self, cx: TaskContext) -> TaskFuture;

    /// Whether a failure of this task stops the whole workflow (no edge is
    /// followed and running tasks are cancelled), like `abort`.
    fn aborts(&self) -> bool {
        false
    }
}
