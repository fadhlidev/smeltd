//! The scheduler, driven by a fake clock: baseline, fires, overlap and
//! misfire policies, disabled schedules, changed patterns, failures.

use std::sync::Arc;

use jiff::Timestamp;
use smeltd_spec::schedule::{Misfire, Overlap, Schedule, parse_schedule_file};

use super::schedule_yaml;
use crate::Project;
use crate::files::Files;
use crate::runs::tests::{pipeline, quiet_pipeline};
use crate::runs::{RunState, Runs, RunsState};
use crate::schedules::scheduler::{Due, MISFIRE_GRACE, decide, pattern_key};
use crate::schedules::{LastFire, Plan, Scheduler, States};
use crate::test_util::{empty_store, temp_dir};

/// The instant written as RFC 3339 text.
fn at(s: &str) -> Timestamp {
    s.parse().expect("timestamp")
}

/// The schedule written as `yaml`.
fn sched(yaml: &str) -> Schedule {
    parse_schedule_file(yaml).expect("schedule")
}

/// The plan of `s`.
fn plan(s: &Schedule) -> Plan {
    Plan::new(&s.cron, s.timezone.as_deref().unwrap_or("UTC")).expect("plan")
}

/// A state of `s` counted up to `fired_at`.
fn last(s: &Schedule, fired_at: &str) -> LastFire {
    LastFire {
        fired_at: Some(fired_at.into()),
        pattern: Some(pattern_key(s)),
        ..LastFire::default()
    }
}

/// [`decide`] counts from the first look, fires once per due instant
/// (several missed ones count as one), follows `misfire` past the grace
/// and passes fires by when disabled.
#[test]
fn decides_from_the_clock() {
    let s = sched(&schedule_yaml("*/10 * * * *", ""));
    let p = plan(&s);
    let now = at("2026-01-01T00:05:00Z");
    assert_eq!(
        decide(&s, &p, &LastFire::default(), now),
        Due::Baseline(now)
    );
    let other = LastFire {
        pattern: Some("@daily UTC".into()),
        ..last(&s, "2026-01-01T00:00:00Z")
    };
    assert_eq!(decide(&s, &p, &other, now), Due::Baseline(now));
    let broken = LastFire {
        fired_at: Some("yesterday".into()),
        ..last(&s, "")
    };
    assert_eq!(decide(&s, &p, &broken, now), Due::Baseline(now));

    let l = last(&s, "2026-01-01T00:05:00Z");
    assert_eq!(decide(&s, &p, &l, at("2026-01-01T00:09:59Z")), Due::Wait);
    let ten = at("2026-01-01T00:10:00Z");
    assert_eq!(decide(&s, &p, &l, ten), Due::Fire(ten));
    let soon = ten.checked_add(MISFIRE_GRACE).expect("time");
    assert_eq!(decide(&s, &p, &l, soon), Due::Fire(ten));
    let late = at("2026-01-01T03:01:30Z");
    let last_due = at("2026-01-01T03:00:00Z");
    assert_eq!(decide(&s, &p, &l, late), Due::Fire(last_due), "run once");
    let skip = Schedule {
        misfire: Misfire::Skip,
        ..s.clone()
    };
    assert_eq!(decide(&skip, &p, &l, late), Due::Miss(last_due));
    assert_eq!(decide(&skip, &p, &l, soon), Due::Fire(ten));
    let off = Schedule {
        enabled: false,
        ..s.clone()
    };
    assert_eq!(decide(&off, &p, &l, ten), Due::Off(ten));
    assert_eq!(decide(&off, &p, &l, at("2026-01-01T00:06:00Z")), Due::Wait);
}

/// A project holding `p.pipeline.yaml` (`src`) and the schedule `job`
/// (`yaml`), with its scheduler and state store.
struct Fixture {
    /// Project folder.
    dir: std::path::PathBuf,
    /// Runs the scheduler starts.
    runs: Arc<Runs>,
    /// The scheduler.
    sch: Scheduler,
    /// Its state store.
    states: States,
}

impl Fixture {
    /// The fixture; `runs` is the run registry used.
    fn new(name: &str, src: &str, yaml: &str, runs: Arc<Runs>) -> Self {
        let dir = temp_dir(name);
        std::fs::write(dir.join("p.pipeline.yaml"), src).expect("pipeline");
        std::fs::create_dir_all(dir.join("schedules")).expect("dir");
        std::fs::write(dir.join("schedules/job.yaml"), yaml).expect("schedule");
        let project = Arc::new(Project::open(&dir).expect("project"));
        let files = Arc::new(Files::open(&dir).expect("files"));
        let st = RunsState {
            secrets: empty_store(),
            project,
            files,
            runs: Arc::clone(&runs),
        };
        Self {
            states: States::new(&dir),
            sch: Scheduler::new(st),
            dir,
            runs,
        }
    }

    /// Ticks at `t` and returns the state of `job`.
    async fn tick(&self, t: &str) -> LastFire {
        self.sch.tick(at(t)).await;
        self.states.read("job")
    }

    /// The run `id`, waited for until it ended.
    async fn finish(&self, id: &str) {
        self.runs.get(id).expect("run").finished().await;
    }
}

/// The first look only counts; a due fire starts a run tagged with the
/// schedule, its params and env; the state survives a new scheduler.
#[tokio::test]
async fn starts_due_runs() {
    let yaml = schedule_yaml("*/10 * * * *", "env: prod\nparams: { N: 2 }\n");
    let f = Fixture::new("sched-start", &pipeline("'${N}'"), &yaml, Arc::default());
    std::fs::create_dir_all(f.dir.join("env")).expect("env");
    std::fs::write(f.dir.join("env/prod.yaml"), "X: 1\n").expect("env");
    let l = f.tick("2026-01-01T00:05:00Z").await;
    assert_eq!(l.fired_at.as_deref(), Some("2026-01-01T00:05:00Z"));
    assert_eq!(l.outcome, None);
    assert!(f.runs.list().is_empty());
    let l = f.tick("2026-01-01T00:09:00Z").await;
    assert_eq!(l.outcome, None, "nothing due yet");

    let l = f.tick("2026-01-01T00:10:01Z").await;
    assert_eq!(l.outcome.as_deref(), Some("started"), "{l:?}");
    assert_eq!(l.fired_at.as_deref(), Some("2026-01-01T00:10:00Z"));
    let id = l.run_id.clone().expect("run id");
    f.finish(&id).await;
    let run = f.runs.get(&id).expect("run");
    assert_eq!(run.meta.schedule.as_deref(), Some("job"));
    assert_eq!(run.meta.env.as_deref(), Some("prod"));
    match run.current() {
        RunState::Done(o) => {
            let r = o.report.as_ref().expect("report");
            assert_eq!(r.steps[1].records_in, 2, "{r:?}");
        }
        RunState::Running => unreachable!("finished"),
    }
    let again = f.tick("2026-01-01T00:10:30Z").await;
    assert_eq!(again, l, "a fire starts once");
    assert_eq!(f.runs.list().len(), 1);
}

/// `skip` drops a fire while the previous run goes; `queue` keeps one
/// and starts it once that run ended.
#[tokio::test]
async fn applies_the_overlap_policy() {
    let endless = quiet_pipeline("10000000000000");
    for (overlap, name) in [
        (Overlap::Skip, "sched-skip"),
        (Overlap::Queue, "sched-queue"),
    ] {
        let extra = if overlap == Overlap::Queue {
            "overlap: queue\n"
        } else {
            ""
        };
        let yaml = schedule_yaml("* * * * *", extra);
        let f = Fixture::new(name, &endless, &yaml, Arc::default());
        f.tick("2026-01-01T00:00:30Z").await;
        let first = f.tick("2026-01-01T00:01:00Z").await;
        let id = first.run_id.clone().expect("first run");
        let l = f.tick("2026-01-01T00:02:00Z").await;
        let want = if overlap == Overlap::Queue {
            "queued"
        } else {
            "skipped"
        };
        assert_eq!(l.outcome.as_deref(), Some(want));
        assert_eq!(l.run_id.as_deref(), Some(id.as_str()));
        let still = f.tick("2026-01-01T00:02:10Z").await;
        assert_eq!(still, l, "waits while the run goes");
        f.runs.get(&id).expect("run").cancel.cancel();
        f.finish(&id).await;
        let l = f.tick("2026-01-01T00:02:20Z").await;
        if overlap == Overlap::Queue {
            assert_eq!(l.outcome.as_deref(), Some("started"), "{l:?}");
            assert_ne!(l.run_id.as_deref(), Some(id.as_str()));
            let next = l.run_id.clone().expect("next run");
            f.runs.get(&next).expect("run").cancel.cancel();
            f.finish(&next).await;
        } else {
            assert_eq!(l.outcome.as_deref(), Some("skipped"), "no catch-up");
        }
    }
}

/// Misfires run once or are dropped; a disabled schedule passes its
/// fires by (and drops a queued one); a changed pattern starts afresh.
#[tokio::test]
async fn handles_misfires_and_changes() {
    let src = pipeline("1");
    let f = Fixture::new(
        "sched-misfire",
        &src,
        &schedule_yaml("0 * * * *", "misfire: skip\n"),
        Arc::default(),
    );
    f.tick("2026-01-01T00:30:00Z").await;
    let l = f.tick("2026-01-01T05:30:00Z").await;
    assert_eq!(l.outcome.as_deref(), Some("missed"));
    assert_eq!(l.fired_at.as_deref(), Some("2026-01-01T05:00:00Z"));
    assert!(f.runs.list().is_empty());

    let job = f.dir.join("schedules/job.yaml");
    std::fs::write(&job, schedule_yaml("0 * * * *", "")).expect("write");
    let l = f.tick("2026-01-01T07:30:00Z").await;
    assert_eq!(l.outcome.as_deref(), Some("started"), "run once");
    f.finish(l.run_id.as_deref().expect("id")).await;

    std::fs::write(&job, schedule_yaml("0 * * * *", "enabled: false\n")).expect("write");
    let l = f.tick("2026-01-01T08:00:05Z").await;
    assert_eq!(l.outcome.as_deref(), Some("disabled"));
    assert_eq!(f.runs.list().len(), 1);

    std::fs::write(&job, schedule_yaml("30 * * * *", "")).expect("write");
    let l = f.tick("2026-01-01T09:45:00Z").await;
    assert_eq!(l.fired_at.as_deref(), Some("2026-01-01T09:45:00Z"));
    assert_eq!(l.outcome, None, "a new pattern counts from now");
    assert_eq!(f.runs.list().len(), 1);
}

/// A run that can't start is noted with why; bad or vanished files are
/// left alone; a queued fire of a disabled schedule doesn't start.
#[tokio::test]
async fn notes_failures() {
    let f = Fixture::new(
        "sched-fail",
        "not: a pipeline\n",
        &schedule_yaml("* * * * *", ""),
        Arc::default(),
    );
    std::fs::write(f.dir.join("schedules/bad.yaml"), "nope\n").expect("write");
    std::fs::write(
        f.dir.join("schedules/odd.yaml"),
        schedule_yaml("99 * * * *", ""),
    )
    .expect("write");
    f.tick("2026-01-01T00:00:30Z").await;
    let l = f.tick("2026-01-01T00:01:00Z").await;
    assert_eq!(l.outcome.as_deref(), Some("failed"));
    assert!(l.error.as_deref().is_some_and(|e| !e.is_empty()), "{l:?}");
    assert!(!f.dir.join(".smeltd/schedules/bad.json").exists());
    assert!(!f.dir.join(".smeltd/schedules/odd.json").exists());

    let queued = LastFire {
        outcome: Some("queued".into()),
        ..l.clone()
    };
    f.states.write("job", &queued).expect("state");
    let job = f.dir.join("schedules/job.yaml");
    std::fs::write(&job, schedule_yaml("* * * * *", "enabled: false\n")).expect("write");
    assert_eq!(f.tick("2026-01-01T00:01:10Z").await, queued);

    std::fs::remove_dir_all(f.dir.join("schedules")).expect("remove");
    f.tick("2026-01-01T00:05:00Z").await;
}

/// A full run queue turns a fire into a failure, and the loop stops when
/// its token is cancelled.
#[tokio::test]
async fn reports_a_full_queue_and_stops() {
    let limits = crate::runs::Limits {
        concurrent: 1,
        queued: 0,
    };
    let runs = Arc::new(Runs::default().with_limits(limits));
    let yaml = schedule_yaml("* * * * *", "overlap: queue\n");
    let f = Fixture::new("sched-full", &quiet_pipeline("10000000000000"), &yaml, runs);
    let other = Fixture::new(
        "sched-full-b",
        &quiet_pipeline("10000000000000"),
        &yaml,
        Arc::clone(&f.runs),
    );
    other.tick("2026-01-01T00:00:30Z").await;
    let busy = other.tick("2026-01-01T00:01:00Z").await;
    let busy = busy.run_id.expect("busy run");
    f.tick("2026-01-01T00:00:30Z").await;
    let l = f.tick("2026-01-01T00:01:00Z").await;
    assert_eq!(l.outcome.as_deref(), Some("failed"), "{l:?}");
    assert!(
        l.error.as_deref().is_some_and(|e| e.contains("queue")),
        "{l:?}"
    );
    f.runs.get(&busy).expect("run").cancel.cancel();
    f.finish(&busy).await;

    let stop = tokio_util::sync::CancellationToken::new();
    let task = crate::schedules::scheduler::spawn(f.sch.clone(), stop.clone());
    stop.cancel();
    tokio::time::timeout(std::time::Duration::from_secs(5), task)
        .await
        .expect("stops")
        .expect("joins");
}
