//! The loop that starts scheduled runs.
//!
//! Every [`TICK`] the scheduler reads the project's schedule files and
//! compares each one's last handled fire (see [`super::state`]) with the
//! clock. Reading the files each time keeps it right when they change by
//! the API, an editor or `git pull`, with nothing to reload.
//!
//! Per schedule, [`decide`] says what the clock asks for, then
//! [`Scheduler::step`] applies the overlap policy against the schedule's
//! previous run. The time is passed in, so tests drive it without waiting.

use std::time::Duration;

use jiff::{SignedDuration, Timestamp};
use smeltd_spec::schedule::{Misfire, Overlap, Schedule};
use tokio_util::sync::CancellationToken;

use super::plan::{DEFAULT_TZ, Plan};
use super::state::{LastFire, States};
use crate::runs::{RunRequest, RunState, RunsState};

/// How often the scheduler looks at the clock.
pub const TICK: Duration = Duration::from_secs(1);

/// A due fire later than this is a misfire (the server was down or
/// stalled) and follows the schedule's `misfire` policy.
pub const MISFIRE_GRACE: SignedDuration = SignedDuration::from_secs(60);

/// What the clock asks of one schedule.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Due {
    /// Nothing is due.
    Wait,
    /// No usable last fire (new schedule or changed pattern): start
    /// counting from this instant, firing nothing for the past.
    Baseline(Timestamp),
    /// Fire for the due instant.
    Fire(Timestamp),
    /// Drop the fires up to this instant (misfire policy `skip`).
    Miss(Timestamp),
    /// The schedule is off: pass the fires up to this instant by.
    Off(Timestamp),
}

/// Text identifying what a [`LastFire`] was counted on: the pattern and
/// time zone of `s`.
pub fn pattern_key(s: &Schedule) -> String {
    format!(
        "{} {}",
        s.cron.trim(),
        s.timezone.as_deref().unwrap_or(DEFAULT_TZ)
    )
}

/// What `s` (planned as `plan`) must do at `now`, given its `last` state.
/// Several missed fires count as one: a schedule never fires twice for a
/// single look at the clock.
pub fn decide(s: &Schedule, plan: &Plan, last: &LastFire, now: Timestamp) -> Due {
    let since = last
        .fired()
        .filter(|_| last.pattern.as_deref() == Some(pattern_key(s).as_str()));
    let Some(since) = since else {
        return Due::Baseline(now);
    };
    let Some(latest) = plan.latest_at(now).filter(|t| *t > since) else {
        return Due::Wait;
    };
    if !s.enabled {
        return Due::Off(latest);
    }
    let late = now.duration_since(latest) > MISFIRE_GRACE;
    if late && s.misfire == Misfire::Skip {
        Due::Miss(latest)
    } else {
        Due::Fire(latest)
    }
}

/// Notes in `next` that the fires up to `at` were passed by with
/// `outcome`; a run queued earlier is dropped with them.
fn pass(next: &mut LastFire, at: Timestamp, outcome: &str) {
    next.fired_at = Some(at.to_string());
    next.outcome = Some(outcome.into());
    next.error = None;
}

/// Starts the runs of a project's schedules.
#[derive(Debug, Clone)]
pub struct Scheduler {
    /// Files, secrets and runs of the project.
    st: RunsState,
    /// What each schedule last did.
    states: States,
}

impl Scheduler {
    /// A scheduler over the project of `st`.
    pub fn new(st: RunsState) -> Self {
        let states = States::new(&st.project.dir);
        Self { st, states }
    }

    /// Ticks every [`TICK`] until `stop` is cancelled.
    pub async fn run(self, stop: CancellationToken) {
        let mut tick = tokio::time::interval(TICK);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                () = stop.cancelled() => break,
                _ = tick.tick() => self.tick(Timestamp::now()).await,
            }
        }
    }

    /// Handles every schedule at `now`. A schedule that can't be read or
    /// planned is left alone (its problems show in the API).
    pub async fn tick(&self, now: Timestamp) {
        let names = match super::names(&self.st.files).await {
            Ok(n) => n,
            Err(e) => {
                tracing::warn!(error = %e.message, "can't list the schedules");
                return;
            }
        };
        for name in names {
            let Ok(Some(s)) = super::read(&self.st.files, &name).await else {
                continue;
            };
            let Ok(plan) = Plan::new(&s.cron, s.timezone.as_deref().unwrap_or(DEFAULT_TZ)) else {
                continue;
            };
            self.step(&name, &s, &plan, now).await;
        }
    }

    /// Whether the run `id` is still going.
    fn busy(&self, id: Option<&str>) -> bool {
        id.and_then(|id| self.st.runs.get(id))
            .is_some_and(|r| matches!(r.current(), RunState::Running))
    }

    /// Applies [`decide`] and the overlap policy to the schedule `name`.
    pub async fn step(&self, name: &str, s: &Schedule, plan: &Plan, now: Timestamp) {
        let last = self.states.read(name);
        let busy = self.busy(last.run_id.as_deref());
        let mut next = LastFire {
            pattern: Some(pattern_key(s)),
            ..last.clone()
        };
        match decide(s, plan, &last, now) {
            Due::Wait => {
                // A fire queued behind the previous run goes once it ended.
                if last.outcome.as_deref() != Some("queued") || busy || !s.enabled {
                    return;
                }
                self.start(name, s, &mut next).await;
            }
            Due::Baseline(at) => {
                next.fired_at = Some(at.to_string());
                next.outcome = None;
                next.error = None;
            }
            Due::Miss(at) => pass(&mut next, at, "missed"),
            Due::Off(at) => pass(&mut next, at, "disabled"),
            Due::Fire(at) => {
                next.fired_at = Some(at.to_string());
                next.error = None;
                match (busy, s.overlap) {
                    (false, _) => self.start(name, s, &mut next).await,
                    (true, Overlap::Skip) => next.outcome = Some("skipped".into()),
                    (true, Overlap::Queue) => next.outcome = Some("queued".into()),
                }
            }
        }
        if let Err(e) = self.states.write(name, &next) {
            tracing::warn!(schedule = name, error = %e, "can't store the schedule state");
        }
    }

    /// Starts the run of `s`, noting the outcome in `next`.
    async fn start(&self, name: &str, s: &Schedule, next: &mut LastFire) {
        match self.launch(name, s).await {
            Ok(id) => {
                tracing::info!(schedule = name, run_id = %id, "scheduled run started");
                next.run_id = Some(id);
                next.outcome = Some("started".into());
                next.error = None;
            }
            Err(msg) => {
                tracing::warn!(schedule = name, error = %msg, "scheduled run can't start");
                next.outcome = Some("failed".into());
                next.error = Some(msg);
            }
        }
    }

    /// Prepares and starts the run of `s`; its id, or why it can't start.
    async fn launch(&self, name: &str, s: &Schedule) -> Result<String, String> {
        let req = RunRequest {
            path: Some(s.path.clone()),
            params: s.params.clone(),
            env: s.env.clone(),
            timeout: s.timeout,
            ..RunRequest::default()
        };
        let st = &self.st;
        let mut p = crate::runs::prepare_run(&req, &st.files, &st.secrets, &st.project.dir)
            .await
            .map_err(|e| e.message)?;
        p.meta.schedule = Some(name.to_owned());
        let started = st.runs.start(p).map_err(|full| {
            format!(
                "The run queue is full ({} waiting); the fire was dropped.",
                full.waiting
            )
        })?;
        Ok(started.run_id)
    }
}

/// Runs `scheduler` on its own task until `stop` is cancelled.
pub fn spawn(scheduler: Scheduler, stop: CancellationToken) -> tokio::task::JoinHandle<()> {
    tokio::spawn(scheduler.run(stop))
}
