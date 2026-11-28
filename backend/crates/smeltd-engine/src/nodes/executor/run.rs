//! The running executor: groups the incoming records and runs the child
//! definition once per group, one group at a time, in arrival order.

use std::sync::Arc;

use arrow_array::RecordBatch;
use smeltd_core::Diagnostic;
use smeltd_spec::Definition;

use super::group::{Group, Grouper, Grouping};
use crate::RunStatus;
use crate::child::params::{self, Params};
use crate::child::{Child, Kind, first_problem};
use crate::pipeline::{Node, NodeEnv, NodeFuture, NodeIo, Rejection};
use crate::report::{StepReport, StepStatus};
use crate::result::{ResultIo, TaskResult};

/// Reason code on records whose child run failed.
const CHILD_FAILED: &str = "child_failed";

/// Runnable executor of either kind.
pub(super) struct Executor {
    /// Pipeline or workflow.
    pub kind: Kind,
    /// The file as written, for messages.
    pub file: Arc<str>,
    /// Values for the child's parameters.
    pub params: Arc<Params>,
    /// How records are grouped.
    pub grouping: Grouping,
}

impl Node for Executor {
    /// Reads the child file once, then runs it for every group as soon as
    /// the group is complete, sending on what each run hands back.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let env = Arc::clone(&io.env);
            let step = format!("{}_executor", self.kind.name());
            let child = Child::load(&env.registry, &env.run, &self.file, self.kind, &step)?;
            let mut grouper = Grouper::new(&self.grouping)?;
            let mut listening = true;
            while let Some(batch) = io.input.recv().await {
                for group in grouper.push(&batch)? {
                    listening = self.handle(&child, &env, &mut io, group).await? && listening;
                }
                if env.cancel.is_cancelled() {
                    return Ok(());
                }
            }
            if let Some(group) = grouper.finish() {
                self.handle(&child, &env, &mut io, group).await?;
            }
            Ok(())
        })
    }
}

impl Executor {
    /// Runs the child for `group`, then sends what it handed back, or
    /// rejects the group when the run failed. Returns `false` once nobody
    /// listens any more (the groups still run: they may write elsewhere).
    ///
    /// # Errors
    /// The child can't be prepared, or failed and there is no error link.
    async fn handle(
        &self,
        child: &Child,
        env: &Arc<NodeEnv>,
        io: &mut NodeIo,
        group: Group,
    ) -> Result<bool, Diagnostic> {
        let first = group.iter().find(|b| b.num_rows() > 0);
        let values = params::resolve(&self.params, first.map(|b| (b, 0)))?;
        let (ctx, ready) = child.prepare(&env.registry, values)?;
        let input = Arc::new(TaskResult {
            records: group.clone(),
            ..TaskResult::default()
        });
        let cancel = env.cancel.child_token();
        let (steps, ended) = match &ready.def {
            Definition::Pipeline(p) => {
                let result = Arc::new(ResultIo::new(input));
                let child_env = Arc::new(NodeEnv::new(
                    Arc::clone(&env.registry),
                    Arc::new(ctx),
                    cancel,
                ));
                let steps = crate::run_pipeline(
                    p,
                    &ready,
                    &result,
                    &child_env,
                    &crate::observe::Quiet,
                    None,
                )
                .await
                .map_err(|e| self.cant_run(&e))?;
                let failed = failure(&self.file, self.kind, &steps, env, None);
                (steps, failed.map_or_else(|| Ok(result.take().0), Err))
            }
            Definition::Workflow(w) => {
                let (steps, status, ended) = Box::pin(crate::workflow::execute(
                    &env.registry,
                    w,
                    &ctx,
                    &cancel,
                    &ready,
                    input,
                    &crate::observe::Quiet,
                ))
                .await
                .map_err(|e| self.cant_run(&e))?;
                let failed = failure(&self.file, self.kind, &steps, env, Some(status));
                (steps, failed.map_or_else(|| Ok(ended.records), Err))
            }
        };
        io.children().add(steps);
        match ended {
            Ok(batches) => {
                let mut listening = true;
                for b in batches {
                    if listening {
                        listening = io.output.send(b).await;
                    }
                }
                Ok(listening)
            }
            Err(d) if env.cancel.is_cancelled() => {
                tracing::debug!(step = %io.step, problem = %d.summary, "stopped by cancel");
                Ok(false)
            }
            Err(d) => reject(io, &group, d).await,
        }
    }

    /// "<Kind> "file" can't run: ...", for a child whose nodes or tasks
    /// can't be built.
    fn cant_run(&self, e: &smeltd_core::Error) -> Diagnostic {
        let (summary, detail) = first_problem(e);
        Diagnostic::error(format!(
            "{} \"{}\" can't run: {summary}",
            self.kind.title(),
            self.file
        ))
        .with_detail(detail)
    }
}

/// The failure of one child run, if it failed: its first step problem, or
/// that it was cancelled (when this run goes on) or ran out of time.
fn failure(
    file: &str,
    kind: Kind,
    steps: &[StepReport],
    env: &NodeEnv,
    status: Option<RunStatus>,
) -> Option<Diagnostic> {
    let title = kind.title();
    if let Some(e) = steps.iter().find_map(|s| s.error.as_ref()) {
        let mut d = Diagnostic::error(format!("{title} \"{file}\" failed: {}", e.summary));
        d.detail = e.detail.clone();
        return Some(d);
    }
    let cancelled = steps.iter().any(|s| s.status == StepStatus::Cancelled)
        || status == Some(RunStatus::Cancelled);
    match status {
        Some(RunStatus::TimedOut) => Some(Diagnostic::error(format!(
            "{title} \"{file}\" ran out of time."
        ))),
        Some(RunStatus::Failed) => Some(Diagnostic::error(format!(
            "{title} \"{file}\" failed: a task failed"
        ))),
        _ if cancelled && !env.cancel.is_cancelled() => Some(Diagnostic::error(format!(
            "{title} \"{file}\" was cancelled."
        ))),
        _ => None,
    }
}

/// Sends every record of `group` down the error link with `d` as reason.
/// Returns whether the error link still listens.
///
/// # Errors
/// `d` itself when there is no error link to catch the group.
async fn reject(io: &mut NodeIo, group: &[RecordBatch], d: Diagnostic) -> Result<bool, Diagnostic> {
    let mut listening = true;
    for b in group.iter().filter(|b| b.num_rows() > 0) {
        let rows: Vec<_> = (0..b.num_rows())
            .map(|row| Rejection::new(row, CHILD_FAILED, d.summary.clone()))
            .collect();
        listening &= io.output.reject(b, &rows).await.map_err(|_| d.clone())?;
    }
    Ok(listening)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Each kind of failed child is worded; a clean one is not a failure.
    #[test]
    fn failure_wording() {
        let env = NodeEnv::default();
        let f = |status| failure("c.yaml", Kind::Workflow, &[], &env, status).map(|d| d.summary);
        assert_eq!(f(Some(RunStatus::Succeeded)), None);
        assert_eq!(f(None), None);
        assert_eq!(
            f(Some(RunStatus::TimedOut)).as_deref(),
            Some("Workflow \"c.yaml\" ran out of time.")
        );
        assert_eq!(
            f(Some(RunStatus::Failed)).as_deref(),
            Some("Workflow \"c.yaml\" failed: a task failed")
        );
        assert_eq!(
            f(Some(RunStatus::Cancelled)).as_deref(),
            Some("Workflow \"c.yaml\" was cancelled.")
        );
        env.cancel.cancel();
        let f = failure(
            "c.yaml",
            Kind::Workflow,
            &[],
            &env,
            Some(RunStatus::Cancelled),
        );
        assert!(f.is_none(), "the whole run stops: not the child's fault");
    }
}
