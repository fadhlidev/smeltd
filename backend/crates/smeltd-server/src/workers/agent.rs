//! `smeltd serve --worker`: joins a server, takes the runs whose labels it
//! has, runs them with this process's project, environment files and
//! secrets, and sends their events and reports back.
//!
//! The worker sends a heartbeat as often as the server asks; when the
//! server forgets it (restart, missed heartbeats) it joins again. On
//! shutdown it cancels its runs, reports them and leaves.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use smeltd_engine::secrets::StoreLocation;
use tokio::sync::{Semaphore, broadcast};
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

use super::client::{Answer, Client, Method};
use super::{Beat, Finish, Job, Registered, Registration, Relayed, WorkerToken};
use crate::files::Files;
use crate::runs::{Live, execute, prepare_job};

/// How often a run's events are sent at most.
const FLUSH_EVERY: Duration = Duration::from_millis(250);
/// Wait before joining again after the server couldn't be reached.
const RETRY: Duration = Duration::from_secs(2);

/// Settings of a worker.
#[derive(Debug, Clone)]
pub struct WorkerConfig {
    /// Server to join, e.g. `http://smeltd:8080` (env
    /// `SMELTD_CONTROL_PLANE`).
    pub control_plane: String,
    /// Token the server expects (env `SMELTD_WORKER_TOKEN`).
    pub token: WorkerToken,
    /// Name shown in Studio (env `SMELTD_WORKER_NAME`).
    pub name: String,
    /// Labels it has (env `SMELTD_WORKER_LABELS`).
    pub labels: Vec<String>,
    /// Runs it takes at once (env `SMELTD_WORKER_SLOTS`).
    pub slots: usize,
    /// Project folder its runs read files, `env/` and `connections/` from.
    pub project: PathBuf,
    /// Secret store of its runs.
    pub secrets: StoreLocation,
}

/// What every task of a joined worker shares.
#[derive(Debug)]
struct Shared {
    /// Calls to the server.
    client: Client,
    /// Project files.
    files: Arc<Files>,
    /// Project folder.
    project: PathBuf,
    /// Secret store.
    secrets: StoreLocation,
    /// Cancel tokens of the runs going, by run id.
    running: Mutex<HashMap<String, CancellationToken>>,
}

impl Shared {
    /// Cancels run `id` if it goes here.
    fn cancel(&self, id: &str) {
        let running = self.running.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(c) = running.get(id) {
            c.cancel();
        }
    }
}

/// Works for the server of `cfg` until `stop` is cancelled.
///
/// # Errors
/// The project can't be opened, or the server refuses the token (a 401
/// or 403 won't fix itself by retrying).
pub async fn work(cfg: WorkerConfig, stop: CancellationToken) -> smeltd_core::Result<()> {
    let project = crate::Project::open(&cfg.project)?;
    let files = Arc::new(Files::open(&project.dir)?);
    let shared = Arc::new(Shared {
        client: Client::new(&cfg.control_plane, cfg.token.clone()),
        files,
        project: project.dir.clone(),
        secrets: cfg.secrets.clone(),
        running: Mutex::default(),
    });
    let info = Registration {
        name: cfg.name.clone(),
        labels: cfg.labels.clone(),
        version: env!("CARGO_PKG_VERSION").to_owned(),
        slots: cfg.slots.max(1),
    };
    let slots = Arc::new(Semaphore::new(info.slots));
    let tasks = TaskTracker::new();
    let mut result = Ok(());
    while !stop.is_cancelled() {
        match join(&shared.client, &info).await {
            Ok(reg) => session(&shared, &reg, &slots, &tasks, &stop).await,
            Err(Joined::Refused(msg)) => {
                result = Err(io(msg));
                break;
            }
            Err(Joined::Later(msg)) => {
                tracing::warn!(error = %msg, "can't join the server; trying again");
                tokio::select! {
                    () = tokio::time::sleep(RETRY) => {}
                    () = stop.cancelled() => {}
                }
            }
        }
    }
    // Runs still going end cancelled and report before the worker leaves.
    for c in shared
        .running
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .values()
    {
        c.cancel();
    }
    tasks.close();
    tasks.wait().await;
    result
}

/// Why joining failed.
#[derive(Debug)]
enum Joined {
    /// The server refused this worker; retrying won't help.
    Refused(String),
    /// The server can't be reached now.
    Later(String),
}

/// An I/O error carrying `msg`.
fn io(msg: String) -> smeltd_core::Error {
    smeltd_core::Error::Io(std::io::Error::other(msg))
}

/// Registers with the server.
async fn join(client: &Client, info: &Registration) -> Result<Registered, Joined> {
    let body = serde_json::to_string(info).unwrap_or_default();
    let a = client
        .call(Method::Post, "/workers", Some(body))
        .await
        .map_err(Joined::Later)?;
    match a.status {
        201 => serde_json::from_str(&a.body).map_err(|e| Joined::Later(e.to_string())),
        400 | 401 | 403 => Err(Joined::Refused(format!(
            "{} refused this worker: {}",
            client.server(),
            message(&a)
        ))),
        _ => Err(Joined::Later(format!("HTTP {}: {}", a.status, message(&a)))),
    }
}

/// The `error.message` of an error answer, else its body.
fn message(a: &Answer) -> String {
    serde_json::from_str::<serde_json::Value>(&a.body)
        .ok()
        .and_then(|v| v["error"]["message"].as_str().map(str::to_owned))
        .unwrap_or_else(|| a.body.clone())
}

/// One registration: heartbeats and claims until the server forgets the
/// worker or `stop` fires.
async fn session(
    shared: &Arc<Shared>,
    reg: &Registered,
    slots: &Arc<Semaphore>,
    tasks: &TaskTracker,
    stop: &CancellationToken,
) {
    tracing::info!(worker_id = %reg.worker_id, server = %shared.client.server(), "worker joined");
    let lost = stop.child_token();
    let beat = tokio::spawn(heartbeats(Arc::clone(shared), reg.clone(), lost.clone()));
    let wid = &reg.worker_id;
    while !lost.is_cancelled() {
        let permit = tokio::select! {
            p = Arc::clone(slots).acquire_owned() => match p { Ok(p) => p, Err(_) => break },
            () = lost.cancelled() => break,
        };
        let path = format!("/workers/{wid}/claim");
        let answer = tokio::select! {
            a = shared.client.call(Method::Post, &path, None) => a,
            () = lost.cancelled() => break,
        };
        match answer {
            Ok(a) if a.status == 200 => match serde_json::from_str::<Job>(&a.body) {
                Ok(job) => {
                    let shared = Arc::clone(shared);
                    let wid = wid.clone();
                    tasks.spawn(async move {
                        run(&shared, &wid, job).await;
                        drop(permit);
                    });
                }
                Err(e) => tracing::warn!(error = %e, "unreadable run from the server"),
            },
            Ok(a) if a.status == 204 => {}
            Ok(a) if a.status == 404 => lost.cancel(),
            Ok(a) => {
                tracing::warn!(status = a.status, error = %message(&a), "claim failed");
                pause(&lost).await;
            }
            Err(e) => {
                tracing::warn!(error = %e, "claim failed");
                pause(&lost).await;
            }
        }
    }
    lost.cancel();
    let _ = beat.await;
    if stop.is_cancelled() {
        // Leave only once the runs reported; leaving first would end them
        // as errors on the server.
        tasks.close();
        tasks.wait().await;
        let _ = shared
            .client
            .call(Method::Delete, &format!("/workers/{wid}"), None)
            .await;
        tracing::info!(worker_id = %wid, "worker left");
    }
}

/// Waits [`RETRY`] unless `lost` fires first.
async fn pause(lost: &CancellationToken) {
    tokio::select! {
        () = tokio::time::sleep(RETRY) => {}
        () = lost.cancelled() => {}
    }
}

/// Sends a heartbeat as often as the server asked until `lost` fires;
/// cancels the runs it lists and fires `lost` when the server forgot the
/// worker.
async fn heartbeats(shared: Arc<Shared>, reg: Registered, lost: CancellationToken) {
    let every = Duration::from_millis(reg.heartbeat_ms.max(100));
    let path = format!("/workers/{}/heartbeat", reg.worker_id);
    loop {
        tokio::select! {
            () = tokio::time::sleep(every) => {}
            () = lost.cancelled() => return,
        }
        match shared.client.call(Method::Post, &path, None).await {
            Ok(a) if a.status == 200 => {
                let beat: Beat = serde_json::from_str(&a.body).unwrap_or_default();
                for id in &beat.cancel {
                    shared.cancel(id);
                }
            }
            Ok(a) if a.status == 404 => {
                tracing::warn!("the server forgot this worker; joining again");
                lost.cancel();
                return;
            }
            Ok(a) => tracing::warn!(status = a.status, error = %message(&a), "heartbeat failed"),
            Err(e) => tracing::warn!(error = %e, "heartbeat failed"),
        }
    }
}

/// Runs `job`, forwarding its events, and reports its end.
async fn run(shared: &Arc<Shared>, wid: &str, job: Job) {
    let id = job.run_id.clone();
    tracing::info!(run_id = %id, "run taken");
    let cancel = CancellationToken::new();
    shared
        .running
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .insert(id.clone(), cancel.clone());
    let finish = match prepare_job(&job, &shared.files, &shared.secrets, &shared.project).await {
        Err(e) => Finish {
            report: None,
            error: Some(e.message),
        },
        Ok(p) => {
            let live = Arc::new(Live::default());
            let rx = live.watch().live;
            let done = CancellationToken::new();
            let forward = rx.map(|rx| {
                tokio::spawn(forward(
                    Arc::clone(shared),
                    format!("/workers/{wid}/runs/{id}/events"),
                    rx,
                    done.clone(),
                    cancel.clone(),
                ))
            });
            let outcome = execute(p, &cancel, &live).await;
            done.cancel();
            if let Some(f) = forward {
                let _ = f.await;
            }
            match outcome {
                Ok(r) => Finish {
                    report: Some(r),
                    error: None,
                },
                Err(e) => Finish {
                    report: None,
                    error: Some(e),
                },
            }
        }
    };
    shared
        .running
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .remove(&id);
    let body = serde_json::to_string(&finish).unwrap_or_default();
    let path = format!("/workers/{wid}/runs/{id}/finish");
    match shared.client.call(Method::Post, &path, Some(body)).await {
        Ok(a) if a.status == 204 => tracing::info!(run_id = %id, "run reported"),
        Ok(a) => {
            tracing::warn!(run_id = %id, status = a.status, error = %message(&a), "report refused")
        }
        Err(e) => tracing::warn!(run_id = %id, error = %e, "can't report the run"),
    }
}

/// Sends the events of `rx` to `path` in batches, at most every
/// [`FLUSH_EVERY`], until `done` fires (then sends what is left). Fires
/// `cancel` when the server says the run was cancelled.
async fn forward(
    shared: Arc<Shared>,
    path: String,
    mut rx: broadcast::Receiver<Arc<str>>,
    done: CancellationToken,
    cancel: CancellationToken,
) {
    let mut ended = false;
    while !ended {
        tokio::select! {
            () = tokio::time::sleep(FLUSH_EVERY) => {}
            () = done.cancelled() => ended = true,
        }
        let mut batch = Vec::new();
        loop {
            match rx.try_recv() {
                Ok(text) => {
                    if let Ok(v) = serde_json::from_str::<serde_json::Value>(&text) {
                        batch.push(v);
                    }
                }
                Err(broadcast::error::TryRecvError::Lagged(_)) => {}
                Err(_) => break,
            }
        }
        if batch.is_empty() {
            continue;
        }
        let body = serde_json::to_string(&batch).unwrap_or_default();
        match shared.client.call(Method::Post, &path, Some(body)).await {
            Ok(a) if a.status == 200 => {
                let r: Relayed = serde_json::from_str(&a.body).unwrap_or_default();
                if r.cancel {
                    cancel.cancel();
                }
            }
            // The server gave up on the run (e.g. it dropped this worker).
            Ok(a) if a.status == 409 => cancel.cancel(),
            Ok(a) => tracing::warn!(status = a.status, error = %message(&a), "events refused"),
            Err(e) => tracing::warn!(error = %e, "can't send run events"),
        }
    }
}
