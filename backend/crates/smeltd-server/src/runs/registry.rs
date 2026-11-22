//! Runs the server has started: each runs on its own task and can be
//! looked up by id while and after it runs.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};

use serde::Serialize;
use smeltd_engine::RunReport;
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

use super::live::Live;
use super::request::Prepared;
use super::{logs, view};

/// How often a running pipeline sends its record counters.
const METRICS_EVERY: std::time::Duration = std::time::Duration::from_secs(1);

/// Where a run is.
#[derive(Debug, Clone)]
pub enum RunState {
    /// Started, not finished.
    Running,
    /// Finished, one way or another.
    Done(Arc<Outcome>),
}

/// How a run ended.
#[derive(Debug)]
pub struct Outcome {
    /// End time, RFC 3339 UTC.
    pub finished_at: String,
    /// What every step did, or why the engine couldn't run it at all (e.g.
    /// a step couldn't be built).
    pub report: Result<RunReport, String>,
}

/// One run: what it is, how to stop it and where it is.
#[derive(Debug)]
pub struct Run {
    /// Run id (UUID v7), also `${run.id}`.
    pub id: String,
    /// Name of the definition.
    pub name: String,
    /// `"pipeline"` or `"workflow"`.
    pub kind: &'static str,
    /// Start time, RFC 3339 UTC.
    pub started_at: String,
    /// Stops every step of the run.
    pub cancel: CancellationToken,
    /// Current state; receivers see every change.
    pub state: watch::Sender<RunState>,
    /// Events for `WS /runs/{id}/events`.
    pub live: Arc<Live>,
}

impl Run {
    /// The state now.
    pub fn current(&self) -> RunState {
        self.state.borrow().clone()
    }

    /// Waits until the run has finished and returns its final state.
    pub async fn finished(&self) -> RunState {
        let mut rx = self.state.subscribe();
        let state = rx
            .wait_for(|s| !matches!(s, RunState::Running))
            .await
            .map(|s| s.clone());
        // The sender lives in `self`, so the channel can't close here.
        state.unwrap_or_else(|_| self.current())
    }
}

/// The time now, RFC 3339 UTC with milliseconds.
fn now() -> String {
    chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
}

/// Every run started by this server, by id.
#[derive(Debug, Default)]
pub struct Runs {
    /// Runs by id.
    all: Mutex<HashMap<String, Arc<Run>>>,
    /// Tasks of runs still going, so shutdown can wait for them.
    tasks: TaskTracker,
    /// Parent of every run's cancel token: cancelled on shutdown.
    shutdown: CancellationToken,
}

/// Short JSON form of a run, the answer to `POST /runs`.
#[derive(Debug, Serialize)]
pub struct Started {
    /// Run id.
    pub run_id: String,
    /// Always `"running"`.
    pub status: &'static str,
    /// Name of the definition.
    pub name: String,
    /// `"pipeline"` or `"workflow"`.
    pub kind: &'static str,
    /// Start time, RFC 3339 UTC.
    pub started_at: String,
}

impl Runs {
    /// The run with id `id`, if this server started it.
    pub fn get(&self, id: &str) -> Option<Arc<Run>> {
        self.lock().get(id).cloned()
    }

    /// Locks the map; a panic elsewhere while holding it leaves the map
    /// itself intact, so poisoning is ignored.
    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<String, Arc<Run>>> {
        self.all.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Starts `p` on its own task and returns at once. The run keeps going
    /// when the client disconnects; it stops on cancel or server shutdown.
    pub fn start(&self, p: Prepared) -> Started {
        let Prepared {
            ready,
            ctx,
            registry,
        } = p;
        let run = Arc::new(Run {
            id: ctx.run_id.clone(),
            name: ready.name().to_owned(),
            kind: ready.kind(),
            started_at: now(),
            cancel: self.shutdown.child_token(),
            state: watch::Sender::new(RunState::Running),
            live: Arc::default(),
        });
        self.lock().insert(run.id.clone(), Arc::clone(&run));
        let started = Started {
            run_id: run.id.clone(),
            status: "running",
            name: run.name.clone(),
            kind: run.kind,
            started_at: run.started_at.clone(),
        };
        self.tasks.spawn(async move {
            let _logs = logs::register(&run.id, &run.live);
            let going = ready.run_observed(&registry, &ctx, &run.cancel, &*run.live);
            tokio::pin!(going);
            let mut tick = tokio::time::interval(METRICS_EVERY);
            tick.tick().await; // the first tick is immediate
            let report = loop {
                tokio::select! {
                    report = &mut going => break report,
                    _ = tick.tick() => run.live.metrics(),
                }
            };
            run.live.metrics();
            let outcome = Outcome {
                finished_at: now(),
                report: report.map_err(|e| e.to_string()),
            };
            run.state.send_replace(RunState::Done(Arc::new(outcome)));
            run.live.finish(&view::detail(&run));
        });
        started
    }

    /// A token cancelled on shutdown, for work that isn't a run (e.g. a
    /// preview) but must stop with the server too.
    pub fn shutdown_token(&self) -> CancellationToken {
        self.shutdown.child_token()
    }

    /// Every run, newest first.
    pub fn list(&self) -> Vec<Arc<Run>> {
        let mut all: Vec<_> = self.lock().values().cloned().collect();
        // UUID v7 ids sort by start time.
        all.sort_by(|a, b| b.id.cmp(&a.id));
        all
    }

    /// Cancels every run and waits until all have stopped; for shutdown.
    pub async fn stop_all(&self) {
        self.shutdown.cancel();
        self.tasks.close();
        self.tasks.wait().await;
    }
}
