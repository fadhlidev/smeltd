//! Runs the server has started: each runs on its own task and can be
//! looked up by id while and after it runs.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};

use serde::Serialize;
use smeltd_engine::RunReport;
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

use super::request::Prepared;

/// Where a run is.
#[derive(Debug, Clone)]
pub enum RunState {
    /// Started, not finished.
    Running,
    /// Finished; the report says whether it succeeded.
    Done(Arc<RunReport>),
    /// The engine couldn't run it (e.g. a step couldn't be built).
    Error(String),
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
        state.unwrap_or_else(|_| RunState::Error("The run was lost.".into()))
    }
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
            started_at: chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
            cancel: self.shutdown.child_token(),
            state: watch::Sender::new(RunState::Running),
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
            let state = match ready.run(&registry, &ctx, &run.cancel).await {
                Ok(report) => RunState::Done(Arc::new(report)),
                Err(e) => RunState::Error(e.to_string()),
            };
            run.state.send_replace(state);
        });
        started
    }

    /// Cancels every run and waits until all have stopped; for shutdown.
    pub async fn stop_all(&self) {
        self.shutdown.cancel();
        self.tasks.close();
        self.tasks.wait().await;
    }
}
