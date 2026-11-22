//! Runs the server has started: each runs on its own task and can be
//! looked up by id while and after it runs. With a [`History`], every run
//! is also stored on disk (see [`super::history`]) and finished runs from
//! earlier server starts are listed too.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex, PoisonError};

use serde::Serialize;
use smeltd_engine::RunReport;
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

use super::history::{self, History, Retention};
use super::live::Live;
use super::request::{Prepared, RunMeta};
use super::view::Summary;
use super::{logs, view};

/// How often a running pipeline sends its record counters.
const METRICS_EVERY: std::time::Duration = std::time::Duration::from_secs(1);
/// Finished runs kept in memory with their events, so late watchers still
/// get the full story; older ones are read from the history.
pub const MEMORY_KEEP: usize = 100;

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
    /// What it was asked with.
    pub meta: RunMeta,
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
    /// Running runs and the latest [`MEMORY_KEEP`] finished ones, by id.
    all: Mutex<HashMap<String, Arc<Run>>>,
    /// Where runs are stored; `None` keeps them in memory only.
    history: Option<History>,
    /// Which stored runs to keep.
    retention: Retention,
    /// Finished runs in the history, by id (oldest first).
    stored: Mutex<BTreeMap<String, Summary>>,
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

/// A run as found by [`Runs::find`].
#[derive(Debug)]
pub enum Found {
    /// Running, or finished recently: full state and events.
    Live(Arc<Run>),
    /// Only in the history: its stored `run.json`.
    Stored(serde_json::Value),
}

impl Runs {
    /// Runs stored in `history`, keeping what `retention` says. Lists the
    /// stored runs (closing those a stopped server cut off) and applies
    /// retention once.
    ///
    /// # Errors
    /// The history folder exists but can't be read.
    pub fn with_history(history: History, retention: Retention) -> std::io::Result<Self> {
        let stored = history.load()?;
        let runs = Self {
            history: Some(history),
            retention,
            stored: Mutex::new(stored),
            ..Self::default()
        };
        runs.prune();
        Ok(runs)
    }

    /// The run history, if runs are stored.
    pub fn history(&self) -> Option<&History> {
        self.history.as_ref()
    }

    /// The run with id `id`, if it is in memory (running or finished
    /// recently).
    pub fn get(&self, id: &str) -> Option<Arc<Run>> {
        self.lock().get(id).cloned()
    }

    /// The run `id`, in memory or else in the history.
    pub fn find(&self, id: &str) -> Option<Found> {
        if let Some(run) = self.get(id) {
            return Some(Found::Live(run));
        }
        if !self.stored_lock().contains_key(id) {
            return None;
        }
        self.history.as_ref()?.detail(id).map(Found::Stored)
    }

    /// Locks the stored summaries; poisoning is ignored like for `all`.
    fn stored_lock(&self) -> std::sync::MutexGuard<'_, BTreeMap<String, Summary>> {
        self.stored.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Deletes stored runs past retention and forgets them.
    fn prune(&self) {
        let Some(h) = &self.history else { return };
        let mut stored = self.stored_lock();
        for id in history::expired(stored.keys(), self.retention) {
            stored.remove(&id);
            h.remove(&id);
        }
    }

    /// Run `run` just finished: stores it, and drops the oldest finished
    /// runs from memory beyond [`MEMORY_KEEP`] (they stay in the history).
    fn finished(&self, run: &Run) {
        let detail = view::detail(run);
        if let Some(h) = &self.history {
            if let Err(e) = h.finish(&run.id, &detail) {
                tracing::warn!(run_id = %run.id, error = %e, "can't store the run");
            }
            self.stored_lock().insert(run.id.clone(), detail.summary);
            self.prune();
        }
        let mut all = self.lock();
        let mut done: Vec<String> = all
            .values()
            .filter(|r| !matches!(r.current(), RunState::Running))
            .map(|r| r.id.clone())
            .collect();
        if done.len() > MEMORY_KEEP && self.history.is_some() {
            done.sort();
            for id in &done[..done.len() - MEMORY_KEEP] {
                all.remove(id);
            }
        }
    }

    /// Locks the map; a panic elsewhere while holding it leaves the map
    /// itself intact, so poisoning is ignored.
    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<String, Arc<Run>>> {
        self.all.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Starts `p` on its own task and returns at once. The run keeps going
    /// when the client disconnects; it stops on cancel or server shutdown.
    pub fn start(self: &Arc<Self>, p: Prepared) -> Started {
        let Prepared {
            ready,
            ctx,
            registry,
            meta,
            src,
        } = p;
        let run = Arc::new(Run {
            id: ctx.run_id.clone(),
            name: ready.name().to_owned(),
            kind: ready.kind(),
            started_at: now(),
            meta,
            cancel: self.shutdown.child_token(),
            state: watch::Sender::new(RunState::Running),
            live: Arc::default(),
        });
        if let Some(h) = &self.history {
            match h.start(&run.id, &src, &view::detail(&run)) {
                Ok(file) => run.live.store_logs(file),
                Err(e) => tracing::warn!(run_id = %run.id, error = %e, "can't store the run"),
            }
        }
        self.lock().insert(run.id.clone(), Arc::clone(&run));
        let started = Started {
            run_id: run.id.clone(),
            status: "running",
            name: run.name.clone(),
            kind: run.kind,
            started_at: run.started_at.clone(),
        };
        // Weak: a finished run must not keep a dropped registry alive.
        let runs = Arc::downgrade(self);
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
            if let Some(runs) = runs.upgrade() {
                runs.finished(&run);
            }
        });
        started
    }

    /// A token cancelled on shutdown, for work that isn't a run (e.g. a
    /// preview) but must stop with the server too.
    pub fn shutdown_token(&self) -> CancellationToken {
        self.shutdown.child_token()
    }

    /// Summaries of every run, in memory and stored, newest first.
    pub fn list(&self) -> Vec<Summary> {
        let mut all: BTreeMap<String, Summary> = self.stored_lock().clone();
        for run in self.lock().values() {
            all.insert(run.id.clone(), view::summary(run));
        }
        // UUID v7 ids sort by start time.
        all.into_values().rev().collect()
    }

    /// Cancels every run and waits until all have stopped; for shutdown.
    pub async fn stop_all(&self) {
        self.shutdown.cancel();
        self.tasks.close();
        self.tasks.wait().await;
    }
}
