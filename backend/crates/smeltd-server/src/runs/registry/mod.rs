//! Runs the server has started: each runs on its own task and can be
//! looked up by id while and after it runs. With a [`History`], every run
//! is also stored on disk (see [`super::history`]) and finished runs from
//! earlier server starts are listed too.
//!
//! With [`Limits`], at most `concurrent` runs go at once; the others wait
//! as `queued`, first come first served, and a full queue refuses new runs.

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};

use serde::Serialize;
use smeltd_engine::debug::{Debugger, Pause};
use smeltd_engine::{RunReport, RunStatus};
use tokio::sync::{Semaphore, watch};
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

use super::history::{self, History, Retention};
use super::live::Live;
use super::request::{Exec, Local, Prepared, RunMeta};
use super::view::Summary;
use super::{logs, view};

mod remote;

pub use remote::{HEARTBEAT, NotAssigned, TokenProblem, UnknownWorker};

/// How often a running pipeline sends its record counters.
pub(super) const METRICS_EVERY: std::time::Duration = std::time::Duration::from_secs(1);
/// Finished runs kept in memory with their events, so late watchers still
/// get the full story; older ones are read from the history.
pub const MEMORY_KEEP: usize = 100;

/// How many runs go at once and how many may wait.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Limits {
    /// Runs going at the same time; 0 = no limit.
    pub concurrent: usize,
    /// Runs waiting for a free slot; past it new runs are refused.
    pub queued: usize,
}

impl Default for Limits {
    /// No limit on running runs (so nothing ever waits), 100 waiting.
    fn default() -> Self {
        Self {
            concurrent: 0,
            queued: 100,
        }
    }
}

/// The queue is full: the run was not accepted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct QueueFull {
    /// Runs already waiting.
    pub waiting: usize,
}

/// Where a run is.
#[derive(Debug, Clone)]
pub enum RunState {
    /// Accepted, waiting for a free slot or going; see [`Run::running`].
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
    /// Time it was accepted, RFC 3339 UTC.
    pub started_at: String,
    /// Milliseconds it waited in the queue, set once it got a slot.
    pub waited_ms: OnceLock<u64>,
    /// What it was asked with.
    pub meta: RunMeta,
    /// Stops every step of the run.
    pub cancel: CancellationToken,
    /// Current state; receivers see every change.
    pub state: watch::Sender<RunState>,
    /// Events for `WS /runs/{id}/events`.
    pub live: Arc<Live>,
    /// Its breakpoints, when it was given some.
    pub debug: Option<Arc<Debugger>>,
    /// Name of the worker that took it, when it runs on one.
    pub worker: OnceLock<String>,
}

impl Run {
    /// Whether the run got a slot and its steps go (or went).
    pub fn running(&self) -> bool {
        self.waited_ms.get().is_some()
    }

    /// Whether a breakpoint holds the run now.
    pub fn paused(&self) -> bool {
        self.debug.as_ref().is_some_and(|d| d.paused().is_some())
    }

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

/// Closes `run` with `report`: sets its state, sends `done` to watchers
/// and stores it (when the registry still exists).
/// Only the first call ends the run; later ones (e.g. a worker reporting
/// a run already given up on) do nothing.
fn end(run: &Run, runs: &std::sync::Weak<Runs>, report: Result<RunReport, String>) {
    let outcome = Arc::new(Outcome {
        finished_at: now(),
        report,
    });
    let ended = run.state.send_if_modified(|s| {
        if matches!(s, RunState::Running) {
            *s = RunState::Done(Arc::clone(&outcome));
            true
        } else {
            false
        }
    });
    if !ended {
        return;
    }
    run.live.finish(&view::detail(run));
    if let Some(runs) = runs.upgrade() {
        runs.finished(run);
    }
}

/// The next pause (`Some(Some)`) or resume (`Some(None)`) of a run's
/// breakpoints; never ready without breakpoints or once they are gone.
async fn next_pause(
    rx: &mut Option<watch::Receiver<Option<Arc<Pause>>>>,
) -> Option<Option<Arc<Pause>>> {
    if let Some(rx) = rx
        && rx.changed().await.is_ok()
    {
        return Some(rx.borrow_and_update().clone());
    }
    std::future::pending().await
}

/// The report of `run` cancelled before it left the queue: no step ran.
fn cancelled_waiting(run: &Run) -> RunReport {
    RunReport {
        run_id: run.id.clone(),
        name: run.name.clone(),
        kind: run.kind,
        status: RunStatus::Cancelled,
        duration_ms: 0,
        steps: Vec::new(),
    }
}

/// The time now, RFC 3339 UTC with milliseconds.
fn now() -> String {
    chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
}

/// Called with every run that ends, after it is stored: run
/// notifications hang here. It must return quickly (start its own task).
pub type OnFinish = Arc<dyn Fn(&view::Detail) + Send + Sync>;

/// An [`OnFinish`] that can sit in a `#[derive(Debug)]` struct.
#[derive(Clone)]
struct Hook(OnFinish);

impl std::fmt::Debug for Hook {
    /// Functions have nothing to show.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("OnFinish")
    }
}

/// Every run started by this server, by id.
#[derive(Debug)]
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
    /// Free run slots; `None` = no limit.
    slots: Option<Arc<Semaphore>>,
    /// Most runs waiting for a slot.
    queue_max: usize,
    /// Runs waiting for a slot now.
    waiting: Arc<AtomicUsize>,
    /// Told about every run that ends, in the order they were added.
    on_finish: Mutex<Vec<Hook>>,
    /// Workers and the runs waiting for one.
    remote: remote::Remote,
    /// One value per type that other features attach (see [`Runs::shared`]).
    attached: Mutex<HashMap<std::any::TypeId, Arc<dyn std::any::Any + Send + Sync>>>,
}

impl Default for Runs {
    /// In memory only, with the default [`Limits`]: runs going to workers
    /// wait too, so the queue limit matters even without local slots.
    fn default() -> Self {
        Self {
            all: Mutex::default(),
            history: None,
            retention: Retention::default(),
            stored: Mutex::default(),
            tasks: TaskTracker::default(),
            shutdown: CancellationToken::default(),
            slots: None,
            queue_max: Limits::default().queued,
            waiting: Arc::default(),
            on_finish: Mutex::default(),
            remote: remote::Remote::default(),
            attached: Mutex::default(),
        }
    }
}

/// Short JSON form of a run, the answer to `POST /runs`.
#[derive(Debug, Serialize, utoipa::ToSchema)]
pub struct Started {
    /// Run id.
    pub run_id: String,
    /// `"running"`, or `"queued"` when it waits for a free slot.
    pub status: &'static str,
    /// Name of the definition.
    pub name: String,
    /// `"pipeline"` or `"workflow"`.
    pub kind: &'static str,
    /// Start time, RFC 3339 UTC.
    pub started_at: String,
}

/// The answer to a start of `run`.
fn started(run: &Run, queued: bool) -> Started {
    Started {
        run_id: run.id.clone(),
        status: if queued { "queued" } else { "running" },
        name: run.name.clone(),
        kind: run.kind,
        started_at: run.started_at.clone(),
    }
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

    /// Lets at most `limits.concurrent` runs go at once (see [`Limits`]).
    #[must_use]
    pub fn with_limits(mut self, limits: Limits) -> Self {
        self.slots = (limits.concurrent > 0).then(|| Arc::new(Semaphore::new(limits.concurrent)));
        self.queue_max = limits.queued;
        self
    }

    /// Calls `hook` with every run that ends (see [`OnFinish`]).
    #[must_use]
    pub fn with_on_finish(self, hook: OnFinish) -> Self {
        self.on_finish(hook);
        self
    }

    /// Also calls `hook` with every run that ends from now on, after the
    /// hooks added before it; for features that get the registry shared.
    pub fn on_finish(&self, hook: OnFinish) {
        self.on_finish
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(Hook(hook));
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
        // Copied out so a hook may add hooks without a deadlock.
        let hooks = self
            .on_finish
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        for Hook(hook) in &hooks {
            hook(&detail);
        }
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
    ///
    /// Without a free slot the run waits in the queue first (cancel and
    /// stopping the server end it there too).
    ///
    /// # Errors
    /// No free slot and the queue is full.
    pub fn start(self: &Arc<Self>, p: Prepared) -> Result<Started, QueueFull> {
        let Prepared {
            run_id,
            name,
            kind,
            meta,
            src,
            exec,
        } = p;
        let local = match exec {
            Exec::Here(local) => *local,
            Exec::Worker => return self.start_remote(run_id, name, kind, meta, src),
        };
        let slot = match &self.slots {
            None => None,
            Some(slots) => match Arc::clone(slots).try_acquire_owned() {
                Ok(permit) => Some(Ok(permit)),
                Err(_) => {
                    let waiting = self.waiting.fetch_add(1, Ordering::SeqCst);
                    if waiting >= self.queue_max {
                        self.waiting.fetch_sub(1, Ordering::SeqCst);
                        return Err(QueueFull { waiting });
                    }
                    Some(Err(Arc::clone(slots)))
                }
            },
        };
        let Local {
            ready,
            ctx,
            registry,
            debug,
        } = local;
        let run = self.admit(run_id, name, kind, meta, &src, debug);
        let queued = matches!(slot, Some(Err(_)));
        if !queued {
            let _ = run.waited_ms.set(0);
        }
        let started = started(&run, queued);
        // Weak: a finished run must not keep a dropped registry alive.
        let runs = Arc::downgrade(self);
        let waiting = Arc::clone(&self.waiting);
        self.tasks.spawn(async move {
            // Held until the run ends, so the next one in line can go.
            let _slot = match slot {
                Some(Err(slots)) => {
                    let since = std::time::Instant::now();
                    let got = tokio::select! {
                        p = slots.acquire_owned() => p.ok(),
                        () = run.cancel.cancelled() => None,
                    };
                    waiting.fetch_sub(1, Ordering::SeqCst);
                    let Some(permit) = got else {
                        end(&run, &runs, Ok(cancelled_waiting(&run)));
                        return;
                    };
                    let ms = u64::try_from(since.elapsed().as_millis()).unwrap_or(u64::MAX);
                    let _ = run.waited_ms.set(ms);
                    Some(permit)
                }
                Some(Ok(permit)) => Some(permit),
                None => None,
            };
            let _logs = logs::register(&run.id, &run.live);
            let debug = run.debug.as_ref();
            let going = ready.run_debugged(&registry, &ctx, &run.cancel, &*run.live, debug);
            tokio::pin!(going);
            let mut pauses = debug.map(|d| d.subscribe());
            let mut tick = tokio::time::interval(METRICS_EVERY);
            tick.tick().await; // the first tick is immediate
            let report = loop {
                tokio::select! {
                    report = &mut going => break report,
                    _ = tick.tick() => run.live.metrics(),
                    Some(pause) = next_pause(&mut pauses) => {
                        run.live.metrics();
                        run.live.pause(pause.as_deref());
                    }
                }
            };
            run.live.metrics();
            end(&run, &runs, report.map_err(|e| e.to_string()));
        });
        Ok(started)
    }

    /// A new run in memory and in the history, not going yet.
    fn admit(
        &self,
        id: String,
        name: String,
        kind: &'static str,
        meta: RunMeta,
        src: &str,
        debug: Option<Arc<Debugger>>,
    ) -> Arc<Run> {
        let run = Arc::new(Run {
            id,
            name,
            kind,
            started_at: now(),
            waited_ms: OnceLock::new(),
            meta,
            cancel: self.shutdown.child_token(),
            state: watch::Sender::new(RunState::Running),
            live: Arc::default(),
            debug,
            worker: OnceLock::new(),
        });
        if let Some(h) = &self.history {
            match h.start(&run.id, src, &view::detail(&run)) {
                Ok(file) => run.live.store_logs(file),
                Err(e) => tracing::warn!(run_id = %run.id, error = %e, "can't store the run"),
            }
        }
        self.lock().insert(run.id.clone(), Arc::clone(&run));
        run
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

    /// The `T` attached to these runs, made by `init` on the first call;
    /// later calls get the same one. Lets a feature keep one state per
    /// registry (e.g. counters fed by an [`OnFinish`] hook) however often
    /// its routes are built.
    pub fn shared<T: Send + Sync + 'static>(&self, init: impl FnOnce(&Self) -> Arc<T>) -> Arc<T> {
        let id = std::any::TypeId::of::<T>();
        let mut attached = self.attached.lock().unwrap_or_else(PoisonError::into_inner);
        let any = match attached.get(&id) {
            Some(any) => Arc::clone(any),
            None => {
                let made: Arc<dyn std::any::Any + Send + Sync> = init(self);
                attached.insert(id, Arc::clone(&made));
                made
            }
        };
        drop(attached);
        // Stored under T's own TypeId, so the downcast can't fail.
        any.downcast::<T>()
            .unwrap_or_else(|_| unreachable!("keyed by type"))
    }

    /// Summaries of the runs not finished yet (queued, running, paused or
    /// cancelling), in no particular order; cheap, it reads no history.
    pub fn going(&self) -> Vec<Summary> {
        self.lock()
            .values()
            .filter(|r| matches!(r.current(), RunState::Running))
            .map(|r| view::summary(r))
            .collect()
    }

    /// Cancels every run and waits until all have stopped; for shutdown.
    pub async fn stop_all(&self) {
        self.shutdown.cancel();
        self.tasks.close();
        self.tasks.wait().await;
    }
}
