//! Workflow executor: tasks run along edges, starting from the one task
//! nothing leads into.
//!
//! When a task run ends, every edge leaving it whose condition matches the
//! outcome (`always`, `on_success`, `on_failure`) starts its target with the
//! run's [`TaskResult`]. Several edges firing at once run their targets side
//! by side (fork). Each firing starts a new run, so an edge back to an earlier
//! task loops until an edge leads out. A task with `for_each_record` runs once
//! per record of the result it receives, one after another, and hands on the
//! results of all those runs combined.
//!
//! A failure that no edge handles fails the run; other branches still finish.
//! A task that [aborts](Task::aborts) cancels everything still running. Tasks
//! nothing reached are reported `skipped`.

mod task;
#[cfg(test)]
mod tests;
mod tries;

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow_array::RecordBatch;
use smeltd_core::{Diagnostic, Diagnostics, Error, KeyPath, Result};
use smeltd_spec::Workflow;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;
use tracing::Instrument;

pub use task::{Task, TaskContext, TaskFuture, TaskResult};

use crate::observe::Observer;
use crate::registry::Registry;
use crate::report::{
    Children, RETRIES_KEPT, Retried, RunStatus, StepReport, StepStatus, throughput,
};
use crate::vars::{Hider, Prepared, RunContext, RunVars};

/// How one task run (or one `for_each_record` series) ended.
enum Outcome {
    /// Succeeded with this result.
    Done(TaskResult),
    /// Stopped by the run's cancel token.
    Cancelled,
    /// Returned a problem.
    Failed(Diagnostic),
}

/// What one started task did, sent back to the executor loop.
struct End {
    /// How the last run ended.
    outcome: Outcome,
    /// Runs made (several with `for_each_record`).
    runs: u32,
    /// Summed counters of every run.
    counts: [u64; 3],
    /// Wall time of all runs.
    took: Duration,
    /// Failed tries that were tried again.
    retries: Vec<Retried>,
}

/// What a task did over the whole workflow run, summed over its runs.
#[derive(Default)]
struct Tally {
    /// Times it ran.
    runs: u32,
    /// Status of the last run, `None` if it never ran.
    status: Option<StepStatus>,
    /// Problem of the last run, when it failed.
    error: Option<Diagnostic>,
    /// Records in / out / error over all runs.
    counts: [u64; 3],
    /// Wall time over all runs.
    took: Duration,
    /// The latest [`RETRIES_KEPT`] failed tries that were tried again.
    retries: Vec<Retried>,
}

/// Shared by every task run of one workflow run.
struct Env {
    /// Built tasks, in file order.
    tasks: Vec<Arc<dyn Task>>,
    /// `timeout` and `retry` of every task, in file order.
    timing: Vec<tries::Timing>,
    /// Hides secret values in the problems of retried tries.
    hide: Hider,
    /// Step types and run context handed to tasks.
    registry: Arc<Registry>,
    /// The workflow's run context.
    run: Arc<RunContext>,
    /// Variables of the run, for tasks reading them.
    vars: Arc<RunVars>,
    /// Child of the caller's token, cancelled by an abort too.
    cancel: CancellationToken,
    /// Per task, in file order: steps of the definitions it ran.
    children: Vec<Arc<Children>>,
}

/// Runs `w` from its start task, which receives `input`, and returns one
/// report per task in file order, the run status, and the result the run
/// ends with: the results of every task run that succeeded without an edge
/// leading on (branch ends), combined in the order they ended.
///
/// # Errors
/// [`Error::InvalidDefinition`] if a task can't be built from its config.
/// Failures while running are in the reports.
pub(crate) async fn execute(
    registry: &Registry,
    w: &Workflow,
    ctx: &RunContext,
    cancel: &CancellationToken,
    ready: &Prepared,
    input: Arc<TaskResult>,
    obs: &dyn Observer,
) -> Result<(Vec<StepReport>, RunStatus, TaskResult)> {
    let env = Arc::new(Env {
        tasks: build(registry, w)?,
        timing: w.tasks.iter().map(tries::Timing::of).collect(),
        hide: ready.hider(),
        registry: Arc::new(registry.clone()),
        run: Arc::new(ctx.clone()),
        vars: Arc::clone(&ready.vars),
        cancel: cancel.child_token(),
        children: w.tasks.iter().map(|_| Arc::default()).collect(),
    });
    let mut tally: Vec<Tally> = w.tasks.iter().map(|_| Tally::default()).collect();
    let mut running = Running::default();
    let mut unhandled = false;
    let mut ended = TaskResult::default();
    let first = start_task(w);
    obs.step_started(&w.tasks[first].id);
    running.start(&env, w, first, input);

    while let Some((i, mut end)) = running.next().await {
        let t = &w.tasks[i];
        let outcome = std::mem::replace(&mut end.outcome, Outcome::Cancelled);
        let (status, mut error, succeeded) = match outcome {
            Outcome::Done(result) => (StepStatus::Succeeded, None, Some(Arc::new(result))),
            Outcome::Cancelled => (StepStatus::Cancelled, None, None),
            Outcome::Failed(d) => (StepStatus::Failed, Some(d.at_step(&t.id)), None),
        };
        if let Some(e) = error.as_mut() {
            ready.hide_diagnostic(e);
        }
        log_run(t, status, &end, error.as_ref());
        let failed = status == StepStatus::Failed;
        if failed && env.tasks[i].aborts() {
            env.cancel.cancel();
            unhandled = true;
        } else if failed || succeeded.is_some() {
            let next = succeeded.unwrap_or_default();
            let mut fired = false;
            for e in w.edges.iter().filter(|e| e.from == t.id) {
                if e.when.fires(!failed) && !env.cancel.is_cancelled() {
                    let to = w
                        .tasks
                        .iter()
                        .position(|x| x.id == e.to)
                        .expect("edge checked");
                    obs.step_started(&w.tasks[to].id);
                    running.start(&env, w, to, Arc::clone(&next));
                    fired = true;
                }
            }
            unhandled |= failed && !fired;
            if !failed && !fired {
                ended.append(Arc::unwrap_or_clone(next));
            }
        }
        let s = &mut tally[i];
        s.runs += end.runs;
        s.status = Some(status);
        s.error = error;
        s.took += end.took;
        for (sum, n) in s.counts.iter_mut().zip(end.counts) {
            *sum += n;
        }
        s.retries.append(&mut end.retries);
        let extra = s.retries.len().saturating_sub(RETRIES_KEPT);
        s.retries.drain(..extra);
        obs.step_finished(&report(t, s, &env.children[i]));
    }

    let reports: Vec<StepReport> = w
        .tasks
        .iter()
        .zip(tally)
        .zip(&env.children)
        .map(|((t, s), c)| report(t, &s, c))
        .collect();
    let status = if unhandled {
        RunStatus::Failed
    } else if cancel.is_cancelled() || reports.iter().any(|r| r.status == StepStatus::Cancelled) {
        RunStatus::Cancelled
    } else {
        RunStatus::Succeeded
    };
    Ok((reports, status, ended))
}

/// Task runs in flight, each tagged with the index of its task.
#[derive(Default)]
struct Running {
    /// The tokio tasks.
    set: JoinSet<End>,
    /// Task index of every tokio task, so panics can be put on the right task.
    slots: HashMap<tokio::task::Id, usize>,
}

impl Running {
    /// Starts one firing of task `i` with `previous` as its input.
    fn start(&mut self, env: &Arc<Env>, w: &Workflow, i: usize, previous: Arc<TaskResult>) {
        let id = self.set.spawn(run_task(env, w, i, previous)).id();
        self.slots.insert(id, i);
    }

    /// Waits for the next firing to end; `None` when nothing is running.
    /// A panicked firing ends as a failure.
    async fn next(&mut self) -> Option<(usize, End)> {
        let (id, end) = match self.set.join_next_with_id().await? {
            Ok((id, end)) => (id, end),
            Err(e) => (e.id(), crashed(&e)),
        };
        Some((self.slots.remove(&id).expect("spawned here"), end))
    }
}

/// Builds every task, collecting every config problem with its key path.
fn build(registry: &Registry, w: &Workflow) -> Result<Vec<Arc<dyn Task>>> {
    let mut problems = Diagnostics::new();
    let mut tasks = Vec::with_capacity(w.tasks.len());
    for (i, t) in w.tasks.iter().enumerate() {
        match registry.build_task(&t.id, &t.task_type, &t.config) {
            Ok(task) => tasks.push(task),
            Err(d) => problems.push(d.under(&KeyPath::root().key("tasks").index(i))),
        }
    }
    if problems.is_empty() {
        Ok(tasks)
    } else {
        Err(Error::InvalidDefinition(problems))
    }
}

/// Index of the task no other task leads into (checked by the spec rules).
fn start_task(w: &Workflow) -> usize {
    w.tasks
        .iter()
        .position(|t| !w.edges.iter().any(|e| e.to == t.id && e.from != t.id))
        .unwrap_or(0)
}

/// One firing of task `i`: a single run, or one run per record of
/// `previous` with `for_each_record`, inside the task's log span.
fn run_task(
    env: &Arc<Env>,
    w: &Workflow,
    i: usize,
    previous: Arc<TaskResult>,
) -> impl Future<Output = End> + Send + 'static + use<> {
    let t = &w.tasks[i];
    let span = tracing::info_span!("task", step = %t.id, r#type = %t.task_type);
    let (env, for_each) = (Arc::clone(env), t.for_each_record);
    async move {
        let started = Instant::now();
        let cx = |record| TaskContext {
            previous: Arc::clone(&previous),
            record,
            registry: Arc::clone(&env.registry),
            run: Arc::clone(&env.run),
            vars: Arc::clone(&env.vars),
            cancel: env.cancel.clone(),
            children: Arc::clone(&env.children[i]),
        };
        let task = &env.tasks[i];
        let mut end = End {
            outcome: Outcome::Done(TaskResult::default()),
            runs: 0,
            counts: [0; 3],
            took: Duration::ZERO,
            retries: Vec::new(),
        };
        let records: Vec<Option<RecordBatch>> = if for_each {
            one_per_record(&previous.records)
        } else {
            vec![None]
        };
        let mut combined = TaskResult::default();
        for record in records {
            end.runs += 1;
            // A per-record run read at least the record it was given.
            let given = u64::from(record.is_some());
            let (outcome, mut retried) =
                tries::run(task.as_ref(), cx(record), &env.timing[i], &env.hide).await;
            end.retries.append(&mut retried);
            match outcome {
                Outcome::Done(r) => {
                    let counts = [r.records_in.max(given), r.records_out, r.records_error];
                    for (sum, n) in end.counts.iter_mut().zip(counts) {
                        *sum += n;
                    }
                    combined.append(r);
                }
                other => {
                    end.outcome = other;
                    break;
                }
            }
        }
        if matches!(end.outcome, Outcome::Done(_)) {
            end.outcome = Outcome::Done(combined);
        }
        end.took = started.elapsed();
        end
    }
    .instrument(span)
}

/// Every record of `batches` as its own one-record batch, in order.
fn one_per_record(batches: &[RecordBatch]) -> Vec<Option<RecordBatch>> {
    batches
        .iter()
        .flat_map(|b| (0..b.num_rows()).map(move |r| Some(b.slice(r, 1))))
        .collect()
}

/// The end of a task whose tokio task panicked.
fn crashed(e: &tokio::task::JoinError) -> End {
    End {
        outcome: Outcome::Failed(
            Diagnostic::error("This task stopped unexpectedly.").with_detail(e.to_string()),
        ),
        runs: 1,
        counts: [0; 3],
        took: Duration::ZERO,
        retries: Vec::new(),
    }
}

/// Logs one firing of a task: `info` when it succeeded, `warn` when
/// cancelled, `error` with its (already masked) problem when it failed.
fn log_run(t: &smeltd_spec::Task, status: StepStatus, end: &End, error: Option<&Diagnostic>) {
    macro_rules! finished {
        ($level:ident $(, $extra:tt)*) => {
            tracing::$level!(
                step = %t.id,
                r#type = %t.task_type,
                status = status.as_str(),
                runs = end.runs,
                records_in = end.counts[0],
                records_out = end.counts[1],
                records_error = end.counts[2],
                duration_ms = millis(end.took),
                $($extra,)*
                "task finished"
            )
        };
    }
    match (status, error) {
        (StepStatus::Failed, Some(e)) => {
            let problem = e.summary.as_str();
            let cause = e.detail.as_deref().unwrap_or("");
            finished!(error, problem, cause);
        }
        (StepStatus::Succeeded, _) => finished!(info),
        _ => finished!(warn),
    }
}

/// The report of task `t` from its tally; never-run tasks are `skipped`.
fn report(t: &smeltd_spec::Task, s: &Tally, children: &Children) -> StepReport {
    let [records_in, records_out, records_error] = s.counts;
    StepReport {
        id: t.id.clone(),
        step_type: t.task_type.clone(),
        status: s.status.unwrap_or(StepStatus::Skipped),
        records_in,
        records_out,
        records_error,
        records_per_sec: throughput(records_in, records_out, records_error, s.took),
        duration_ms: millis(s.took),
        runs: Some(s.runs),
        error: s.error.clone(),
        retries: s.retries.clone(),
        children: children.snapshot(),
    }
}

/// Whole milliseconds, saturating.
fn millis(d: Duration) -> u64 {
    u64::try_from(d.as_millis()).unwrap_or(u64::MAX)
}
