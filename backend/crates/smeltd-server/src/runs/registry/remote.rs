//! Runs that go on workers: a run with labels waits here until a worker
//! with all of them claims it; the worker then sends its events and its
//! report back, and they reach watchers, the history and notifications
//! like those of a run on this server.
//!
//! Workers that stop calling (no heartbeat for a while) are dropped by
//! [`Runs::reap`], and the runs they held end as `error`.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

use super::{QueueFull, Run, RunMeta, RunState, Runs, Started, cancelled_waiting, end, now};
use crate::workers::{
    Beat, Finish, Job, Registered, Registration, Relayed, WorkerToken, WorkerView,
};

/// How often workers are asked to send a heartbeat.
pub const HEARTBEAT: Duration = Duration::from_secs(5);

/// No worker has this id (it never joined, left or was dropped): it
/// should join again.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnknownWorker;

/// The run isn't (or is no longer) held by this worker.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NotAssigned;

/// One joined worker.
#[derive(Debug)]
struct Worker {
    /// What it said about itself.
    info: Registration,
    /// When it joined, RFC 3339 UTC.
    registered_at: String,
    /// Its last call.
    seen: Instant,
    /// Its last call, RFC 3339 UTC.
    seen_at: String,
    /// Ids of the runs it holds.
    running: HashSet<String>,
}

impl Worker {
    /// Whether it may take another run.
    fn has_room(&self) -> bool {
        self.running.len() < self.info.slots.max(1)
    }

    /// Whether it has every label `run` asks for.
    fn fits(&self, run: &Run) -> bool {
        run.meta.labels.iter().all(|l| self.info.labels.contains(l))
    }
}

/// A run waiting for a worker.
#[derive(Debug)]
struct Waiting {
    /// The run.
    run: Arc<Run>,
    /// Its definition's YAML.
    src: String,
    /// When it started waiting.
    since: Instant,
}

/// Workers and waiting runs, behind one lock.
#[derive(Debug, Default)]
struct State {
    /// Joined workers by id.
    workers: HashMap<String, Worker>,
    /// Runs waiting for a worker, first come first served.
    waiting: VecDeque<Waiting>,
    /// Runs held by a worker: run id to worker id and run.
    held: HashMap<String, (String, Arc<Run>)>,
}

/// The worker side of [`Runs`].
#[derive(Debug, Default)]
pub(super) struct Remote {
    /// Workers and runs.
    state: Mutex<State>,
    /// Woken when a run starts waiting, so claims waiting for one go on.
    arrived: Notify,
    /// What workers must send as `Authorization: Bearer`; none: workers
    /// can't join.
    token: Option<WorkerToken>,
    /// Cancelled as soon as the server starts shutting down, so waiting
    /// claims answer at once instead of holding up the drain.
    closing: CancellationToken,
}

impl Remote {
    /// Locks the state; a panic while holding it leaves it usable.
    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// What [`Runs::check_worker_token`] found wrong.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TokenProblem {
    /// This server has no worker token, so no worker may join.
    NoneSet,
    /// The token sent is missing or wrong.
    Wrong,
}

impl Runs {
    /// Lets workers that send `token` join (none: no worker may).
    #[must_use]
    pub fn with_worker_token(mut self, token: Option<WorkerToken>) -> Self {
        self.remote.token = token;
        self
    }

    /// Checks the token a worker sent, in constant time so its bytes can't
    /// be guessed from how long the answer takes.
    ///
    /// # Errors
    /// See [`TokenProblem`].
    pub fn check_worker_token(&self, sent: Option<&str>) -> Result<(), TokenProblem> {
        use subtle::ConstantTimeEq;
        let Some(want) = self.remote.token.as_ref().map(WorkerToken::expose) else {
            return Err(TokenProblem::NoneSet);
        };
        let sent = sent.unwrap_or_default();
        if bool::from(want.as_bytes().ct_eq(sent.as_bytes())) {
            Ok(())
        } else {
            Err(TokenProblem::Wrong)
        }
    }

    /// Starts a run that goes on a worker: it waits as `queued` until one
    /// with all its labels claims it.
    ///
    /// # Errors
    /// The queue for workers already holds as many runs as may wait.
    pub(super) fn start_remote(
        self: &Arc<Self>,
        id: String,
        name: String,
        kind: &'static str,
        meta: RunMeta,
        src: String,
    ) -> Result<Started, QueueFull> {
        let waiting = self.remote.lock().waiting.len();
        if waiting >= self.queue_max {
            return Err(QueueFull { waiting });
        }
        let run = self.admit(id, name, kind, meta, &src, None);
        self.remote.lock().waiting.push_back(Waiting {
            run: Arc::clone(&run),
            src,
            since: Instant::now(),
        });
        self.remote.arrived.notify_waiters();
        let runs = Arc::downgrade(self);
        let watched = Arc::clone(&run);
        self.tasks.spawn(async move {
            tokio::select! {
                _ = watched.finished() => {}
                () = watched.cancel.cancelled() => {
                    if let Some(runs) = runs.upgrade() {
                        runs.cancelled_remote(&watched).await;
                    }
                }
            }
        });
        Ok(super::started(&run, true))
    }

    /// `run` was cancelled: still waiting, it ends here; held by a worker,
    /// the worker is told on its next call and reports the end, unless the
    /// server is stopping, which ends it at once.
    async fn cancelled_remote(self: &Arc<Self>, run: &Arc<Run>) {
        let weak = Arc::downgrade(self);
        let was_waiting = {
            let mut st = self.remote.lock();
            let before = st.waiting.len();
            st.waiting.retain(|w| w.run.id != run.id);
            st.waiting.len() != before
        };
        if was_waiting {
            end(run, &weak, Ok(cancelled_waiting(run)));
            return;
        }
        if self.shutdown.is_cancelled() {
            let worker = self.release(&run.id);
            let msg = match worker {
                Some(w) => format!("The server stopped while worker \"{w}\" ran this run."),
                None => "The server stopped while a worker ran this run.".to_owned(),
            };
            end(run, &weak, Err(msg));
            return;
        }
        run.finished().await;
    }

    /// Forgets that a worker holds run `id`; the name of that worker.
    fn release(&self, id: &str) -> Option<String> {
        let mut st = self.remote.lock();
        let (worker, _) = st.held.remove(id)?;
        let w = st.workers.get_mut(&worker)?;
        w.running.remove(id);
        Some(w.info.name.clone())
    }

    /// Adds a worker; it gets a new id every time it joins.
    pub fn register(&self, info: Registration) -> Registered {
        let id = uuid::Uuid::now_v7().to_string();
        tracing::info!(worker_id = %id, name = %info.name, labels = ?info.labels, "worker joined");
        let at = now();
        self.remote.lock().workers.insert(
            id.clone(),
            Worker {
                info,
                registered_at: at.clone(),
                seen: Instant::now(),
                seen_at: at,
                running: HashSet::new(),
            },
        );
        // A run may already wait for this worker's labels.
        self.remote.arrived.notify_waiters();
        Registered {
            worker_id: id,
            heartbeat_ms: u64::try_from(HEARTBEAT.as_millis()).unwrap_or(u64::MAX),
        }
    }

    /// Notes that worker `id` is alive; the runs it holds that were
    /// cancelled.
    ///
    /// # Errors
    /// No worker has this id.
    pub fn heartbeat(&self, id: &str) -> Result<Beat, UnknownWorker> {
        let mut st = self.remote.lock();
        let held: Vec<String> = {
            let w = seen(&mut st, id)?;
            w.running.iter().cloned().collect()
        };
        let cancel = held
            .into_iter()
            .filter(|r| {
                st.held
                    .get(r)
                    .is_some_and(|(_, run)| run.cancel.is_cancelled())
            })
            .collect();
        Ok(Beat { cancel })
    }

    /// Ends every waiting claim with no run and makes later ones answer at
    /// once; called when shutdown starts, before requests drain.
    pub fn close_claims(&self) {
        self.remote.closing.cancel();
    }

    /// Whether [`Runs::close_claims`] was called: the server is stopping.
    pub fn closing(&self) -> bool {
        self.remote.closing.is_cancelled()
    }

    /// The next waiting run worker `id` may take, waiting up to `wait` for
    /// one; `None` when none came.
    ///
    /// # Errors
    /// No worker has this id (also when it was dropped while waiting).
    pub async fn claim(&self, id: &str, wait: Duration) -> Result<Option<Job>, UnknownWorker> {
        let deadline = tokio::time::Instant::now() + wait;
        loop {
            let arrived = self.remote.arrived.notified();
            tokio::pin!(arrived);
            // Registered before looking, so a run added right after can't
            // be missed.
            arrived.as_mut().enable();
            if let Some(job) = self.take(id)? {
                return Ok(Some(job));
            }
            tokio::select! {
                () = arrived => {}
                () = tokio::time::sleep_until(deadline) => return Ok(None),
                () = self.shutdown.cancelled() => return Ok(None),
                () = self.remote.closing.cancelled() => return Ok(None),
            }
        }
    }

    /// Hands worker `id` the first waiting run it fits, if it has room.
    fn take(&self, id: &str) -> Result<Option<Job>, UnknownWorker> {
        let mut st = self.remote.lock();
        if !seen(&mut st, id)?.has_room() {
            return Ok(None);
        }
        let Some(i) = st
            .waiting
            .iter()
            .position(|q| !q.run.cancel.is_cancelled() && fits(&st, id, &q.run))
        else {
            return Ok(None);
        };
        let Some(q) = st.waiting.remove(i) else {
            return Ok(None);
        };
        let ms = u64::try_from(q.since.elapsed().as_millis()).unwrap_or(u64::MAX);
        let _ = q.run.waited_ms.set(ms);
        let name = st.workers.get_mut(id).map(|w| {
            w.running.insert(q.run.id.clone());
            w.info.name.clone()
        });
        if let Some(name) = name {
            let _ = q.run.worker.set(name);
        }
        st.held
            .insert(q.run.id.clone(), (id.to_owned(), Arc::clone(&q.run)));
        tracing::info!(run_id = %q.run.id, worker_id = %id, "run handed to a worker");
        Ok(Some(Job {
            run_id: q.run.id.clone(),
            src: q.src,
            meta: q.run.meta.clone(),
        }))
    }

    /// The run `run_id` held by worker `id`.
    fn held(&self, id: &str, run_id: &str) -> Result<Arc<Run>, NotAssigned> {
        let mut st = self.remote.lock();
        if let Some(w) = st.workers.get_mut(id) {
            w.seen = Instant::now();
            w.seen_at = now();
        }
        match st.held.get(run_id) {
            Some((w, run)) if w == id => Ok(Arc::clone(run)),
            _ => Err(NotAssigned),
        }
    }

    /// Events the worker's own copy of run `run_id` sent; whether the run
    /// was cancelled since.
    ///
    /// # Errors
    /// Worker `id` doesn't hold that run.
    pub fn relay(
        &self,
        id: &str,
        run_id: &str,
        events: &[serde_json::Value],
    ) -> Result<Relayed, NotAssigned> {
        let run = self.held(id, run_id)?;
        for e in events {
            run.live.relay(e);
        }
        Ok(Relayed {
            cancel: run.cancel.is_cancelled(),
        })
    }

    /// Run `run_id` ended on worker `id`: it ends here with `finish`.
    ///
    /// # Errors
    /// Worker `id` doesn't hold that run.
    pub fn finish_remote(
        self: &Arc<Self>,
        id: &str,
        run_id: &str,
        finish: Finish,
    ) -> Result<(), NotAssigned> {
        let run = self.held(id, run_id)?;
        self.release(run_id);
        end(&run, &Arc::downgrade(self), finish.outcome());
        Ok(())
    }

    /// Worker `id` leaves; the runs it still held end as `error`.
    ///
    /// # Errors
    /// No worker has this id.
    pub fn deregister(self: &Arc<Self>, id: &str) -> Result<(), UnknownWorker> {
        if self.drop_workers(|wid, _| wid == id, "left").is_empty() {
            Err(UnknownWorker)
        } else {
            Ok(())
        }
    }

    /// Drops the workers that haven't called for longer than `stale`; the
    /// runs they held end as `error`. Ids of the dropped workers.
    pub fn reap(self: &Arc<Self>, stale: Duration) -> Vec<String> {
        self.drop_workers(|_, w| w.seen.elapsed() > stale, "stopped answering")
    }

    /// Drops every worker `which` picks, ending its runs with an error
    /// saying it `why`. Ids of the dropped workers.
    fn drop_workers(
        self: &Arc<Self>,
        which: impl Fn(&str, &Worker) -> bool,
        why: &str,
    ) -> Vec<String> {
        let mut orphans = Vec::new();
        let mut gone = Vec::new();
        {
            let mut st = self.remote.lock();
            let ids: Vec<String> = st
                .workers
                .iter()
                .filter(|(id, w)| which(id, w))
                .map(|(id, _)| id.clone())
                .collect();
            for id in ids {
                let Some(w) = st.workers.remove(&id) else {
                    continue;
                };
                tracing::warn!(worker_id = %id, name = %w.info.name, "worker {why}");
                for r in &w.running {
                    if let Some((_, run)) = st.held.remove(r) {
                        orphans.push((run, w.info.name.clone()));
                    }
                }
                gone.push(id);
            }
        }
        let weak = Arc::downgrade(self);
        for (run, name) in orphans {
            let msg = format!("Worker \"{name}\" {why} while it ran this run.");
            end(&run, &weak, Err(msg));
        }
        if !gone.is_empty() {
            // Claims of the dropped workers end now as unknown; left waiting,
            // a leaving worker's call would hold its process for the full wait.
            self.remote.arrived.notify_waiters();
        }
        gone
    }

    /// Every joined worker, by name then id.
    pub fn workers(&self) -> Vec<WorkerView> {
        let st = self.remote.lock();
        let mut out: Vec<WorkerView> = st
            .workers
            .iter()
            .map(|(id, w)| {
                let mut running: Vec<String> = w.running.iter().cloned().collect();
                running.sort();
                WorkerView {
                    id: id.clone(),
                    name: w.info.name.clone(),
                    labels: w.info.labels.clone(),
                    version: w.info.version.clone(),
                    slots: w.info.slots.max(1),
                    registered_at: w.registered_at.clone(),
                    last_seen_at: w.seen_at.clone(),
                    running,
                }
            })
            .collect();
        out.sort_by(|a, b| (&a.name, &a.id).cmp(&(&b.name, &b.id)));
        out
    }

    /// Whether run `run` waits for a worker now.
    pub fn waits_for_worker(&self, run: &Run) -> bool {
        matches!(run.current(), RunState::Running)
            && self
                .remote
                .lock()
                .waiting
                .iter()
                .any(|w| w.run.id == run.id)
    }
}

/// Worker `id`, noted as seen now.
fn seen<'a>(st: &'a mut State, id: &str) -> Result<&'a mut Worker, UnknownWorker> {
    let w = st.workers.get_mut(id).ok_or(UnknownWorker)?;
    w.seen = Instant::now();
    w.seen_at = now();
    Ok(w)
}

/// Whether worker `id` of `st` has every label `run` asks for.
fn fits(st: &State, id: &str, run: &Run) -> bool {
    st.workers.get(id).is_some_and(|w| w.fits(run))
}

#[cfg(test)]
mod tests;
