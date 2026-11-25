//! Operations endpoints outside `/api/v1`:
//!
//! - `GET /metrics`: Prometheus text exposition (format 0.0.4) of the
//!   server: runs finished (by kind and status) and how long they took,
//!   records moved per step type, runs going now, workers and their slots,
//!   and the build version.
//! - `GET /readyz`: readiness. 200 while the server takes work; 503 once
//!   it is stopping or its project folder is gone, so a load balancer
//!   sends requests elsewhere. `/healthz` stays the liveness probe.
//!
//! Counters grow from what [`Runs`] reports as runs end (an
//! [`crate::runs::OnFinish`] hook); gauges are read from the registry at
//! each scrape, so they never drift from what the API lists.

use std::path::PathBuf;
use std::sync::{Arc, Mutex, PoisonError};

use axum::Router;
use axum::extract::State;
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use prometheus_client::encoding::{EncodeLabelSet, prometheus_text};
use prometheus_client::metrics::counter::Counter;
use prometheus_client::metrics::family::Family;
use prometheus_client::metrics::gauge::Gauge;
use prometheus_client::metrics::histogram::{Histogram, exponential_buckets};
use prometheus_client::metrics::info::Info;
use prometheus_client::registry::{Registry, Unit};
use serde::Serialize;

use crate::runs::{Detail, OnFinish, Runs};

/// Statuses a run not finished yet can have; each always gets a sample,
/// so a dashboard shows 0 instead of a gap.
const GOING: [&str; 4] = ["queued", "running", "paused", "cancelling"];

/// Labels of a finished run.
#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct RunLabels {
    /// `pipeline` or `workflow`.
    kind: String,
    /// How it ended: `succeeded`, `failed`, `cancelled`, `error`, ...
    status: String,
}

/// Labels of records counted per step type.
#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct RecordLabels {
    /// Node or task type, e.g. `csv_file_input`.
    step_type: String,
    /// `in`, `out` or `error` (records sent to an error link or rejected).
    direction: &'static str,
}

/// Labels of a run gauge.
#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct StatusLabels {
    /// One of [`GOING`].
    status: &'static str,
}

/// Every metric the server exposes, and the registry that encodes them.
#[derive(Debug)]
pub struct Metrics {
    /// What `GET /metrics` encodes.
    registry: Registry,
    /// Runs that ended, by kind and status.
    finished: Family<RunLabels, Counter>,
    /// Seconds a finished run took (runs that couldn't start have none).
    duration: Family<RunLabels, Histogram, fn() -> Histogram>,
    /// Records moved, by step type and direction.
    records: Family<RecordLabels, Counter>,
    /// Runs not finished yet, by status; set at each scrape.
    going: Family<StatusLabels, Gauge>,
    /// Workers joined now; set at each scrape.
    workers: Gauge,
    /// Run slots of every worker together; set at each scrape.
    worker_slots: Gauge,
    /// Runs on workers now; set at each scrape.
    worker_runs: Gauge,
    /// Held while gauges are set and encoded, so two scrapes at once
    /// can't mix their readings.
    scrape: Mutex<()>,
}

/// Buckets of [`Metrics::duration`]: 10 ms up to about 46 hours, each
/// four times the one before.
fn duration_histogram() -> Histogram {
    Histogram::new(exponential_buckets(0.01, 4.0, 12))
}

impl Default for Metrics {
    /// Registers every metric under the `smeltd_` prefix.
    fn default() -> Self {
        let mut registry = Registry::with_prefix("smeltd");
        let finished = Family::<RunLabels, Counter>::default();
        let duration = Family::<RunLabels, Histogram, fn() -> Histogram>::new_with_constructor(
            duration_histogram,
        );
        let records = Family::<RecordLabels, Counter>::default();
        let going = Family::<StatusLabels, Gauge>::default();
        let (workers, worker_slots, worker_runs) =
            (Gauge::default(), Gauge::default(), Gauge::default());
        registry.register(
            "build",
            "Version of the running binary",
            Info::new(vec![("version", smeltd_core::VERSION)]),
        );
        registry.register(
            "runs_finished",
            "Runs that ended, by kind and status",
            finished.clone(),
        );
        registry.register_with_unit(
            "run_duration",
            "How long finished runs took",
            Unit::Seconds,
            duration.clone(),
        );
        registry.register(
            "step_records",
            "Records moved by steps of finished runs, by step type and direction",
            records.clone(),
        );
        registry.register(
            "runs_going",
            "Runs not finished yet, by status",
            going.clone(),
        );
        registry.register("workers", "Workers joined to this server", workers.clone());
        registry.register(
            "worker_slots",
            "Run slots of all workers together",
            worker_slots.clone(),
        );
        registry.register(
            "worker_runs",
            "Runs taken by workers and not ended yet",
            worker_runs.clone(),
        );
        Self {
            registry,
            finished,
            duration,
            records,
            going,
            workers,
            worker_slots,
            worker_runs,
            scrape: Mutex::new(()),
        }
    }
}

impl Metrics {
    /// Counts run `d` that just ended: its outcome, duration and the
    /// records each of its steps moved.
    pub fn count(&self, d: &Detail) {
        let labels = RunLabels {
            kind: d.summary.kind.clone(),
            status: d.summary.status.clone(),
        };
        self.finished.get_or_create(&labels).inc();
        if let Some(ms) = d.summary.duration_ms {
            #[allow(clippy::cast_precision_loss)] // ms fit f64 exactly below 2^53
            self.duration
                .get_or_create(&labels)
                .observe(ms as f64 / 1000.0);
        }
        for step in &d.steps {
            for (direction, n) in [
                ("in", step.records_in),
                ("out", step.records_out),
                ("error", step.records_error),
            ] {
                if n > 0 {
                    let key = RecordLabels {
                        step_type: step.step_type.clone(),
                        direction,
                    };
                    self.records.get_or_create(&key).inc_by(n);
                }
            }
        }
    }

    /// The hook that feeds [`Self::count`]; cheap, it only bumps counters.
    pub fn hook(self: &Arc<Self>) -> OnFinish {
        let me = Arc::clone(self);
        Arc::new(move |d: &Detail| me.count(d))
    }

    /// Every metric in the Prometheus text format, with gauges read from
    /// `runs` now.
    pub fn render(&self, runs: &Runs) -> String {
        let _held = self.scrape.lock().unwrap_or_else(PoisonError::into_inner);
        let going = runs.going();
        for status in GOING {
            let n = going.iter().filter(|r| r.status == status).count();
            self.going
                .get_or_create(&StatusLabels { status })
                .set(gauge(n));
        }
        let workers = runs.workers();
        self.workers.set(gauge(workers.len()));
        self.worker_slots
            .set(gauge(workers.iter().map(|w| w.slots).sum()));
        self.worker_runs
            .set(gauge(workers.iter().map(|w| w.running.len()).sum()));
        let mut out = String::new();
        // Writing to a String can't fail; the encoder has no other error.
        let _ = prometheus_text::encode(&mut out, &self.registry);
        out
    }
}

/// `n` as a gauge value; counts here are far below `i64::MAX`.
fn gauge(n: usize) -> i64 {
    i64::try_from(n).unwrap_or(i64::MAX)
}

/// What the operations routes need.
#[derive(Clone, Debug)]
struct OpsState {
    /// The metrics to encode.
    metrics: Arc<Metrics>,
    /// Runs and workers, for gauges and the stopping flag.
    runs: Arc<Runs>,
    /// The project folder served; readiness checks it is still there.
    project: PathBuf,
}

/// Body of `GET /readyz`.
#[derive(Debug, Serialize)]
struct Ready {
    /// `ready`, `stopping` or `unavailable`.
    status: &'static str,
    /// Why it isn't ready; absent when it is.
    #[serde(skip_serializing_if = "Option::is_none")]
    reason: Option<&'static str>,
}

/// `GET /metrics`: every metric, Prometheus text format 0.0.4.
async fn metrics(State(st): State<OpsState>) -> Response {
    let body = st.metrics.render(&st.runs);
    (
        [(header::CONTENT_TYPE, prometheus_text::CONTENT_TYPE)],
        body,
    )
        .into_response()
}

/// `GET /readyz`: 200 while the server takes work, 503 once it stops or
/// its project folder is gone. Unlike `/healthz` it looks at what the
/// server depends on, so it may flap; a failing probe only takes the
/// server out of rotation, it doesn't restart it.
async fn readyz(State(st): State<OpsState>) -> (StatusCode, axum::Json<Ready>) {
    let (code, status, reason) = if st.runs.closing() {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            "stopping",
            Some("the server is shutting down"),
        )
    } else if !st.project.is_dir() {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            "unavailable",
            Some("the project folder is gone"),
        )
    } else {
        (StatusCode::OK, "ready", None)
    };
    (code, axum::Json(Ready { status, reason }))
}

/// `/metrics` and `/readyz`, mounted at the root. The first call hooks a
/// [`Metrics`] into `runs`; routers built later share it.
pub fn routes(runs: Arc<Runs>, project: PathBuf) -> Router {
    let counted = runs.shared(|r| {
        let m = Arc::new(Metrics::default());
        r.on_finish(m.hook());
        m
    });
    Router::new()
        .route("/metrics", get(metrics))
        .route("/readyz", get(readyz))
        .with_state(OpsState {
            metrics: counted,
            runs,
            project,
        })
}

#[cfg(test)]
mod tests;
