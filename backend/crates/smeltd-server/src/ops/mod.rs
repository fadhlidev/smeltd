//! Operations dashboard aggregation endpoint (`GET /api/v1/ops/summary`).
//!
//! Aggregates run history, live runs, and recent alert events into SLA KPIs,
//! daily duration/outcome trends, and top-failing definitions for Studio's
//! operations dashboard.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use axum::Json;
use axum::extract::{Query, State};
use chrono::{DateTime, Duration, NaiveDate, Utc};
use serde::{Deserialize, Serialize};
use utoipa::{IntoParams, ToSchema};
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;

use crate::alerts::{AlertEvent, AlertStore};
use crate::runs::{Found, Runs, Summary};

/// Default lookback window in days when `days` is omitted.
const DEFAULT_DAYS: u32 = 7;

/// Minimum allowed lookback window in days.
const MIN_DAYS: u32 = 1;

/// Maximum allowed lookback window in days.
const MAX_DAYS: u32 = 90;

/// Maximum number of top failing definitions returned.
const MAX_TOP_FAILURES: usize = 10;

/// Maximum number of recent alert events returned.
const MAX_RECENT_ALERTS: usize = 20;

/// Shared state for operations dashboard endpoints.
#[derive(Clone)]
pub struct OpsState {
    /// Run registry and history.
    pub runs: Arc<Runs>,
    /// Alert rules and recent alert event log.
    pub alerts: Arc<AlertStore>,
}

/// Query parameters for `GET /api/v1/ops/summary`.
#[derive(Debug, Default, Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
pub struct OpsQuery {
    /// Lookback window in days (1–90, default 7).
    pub days: Option<u32>,
}

/// Top-level SLA and health KPIs for the selected lookback window.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct OpsSla {
    /// Total runs started within the window.
    pub total_runs: u64,
    /// Runs that completed with `succeeded`.
    pub succeeded: u64,
    /// Runs that completed with `failed` or `error`.
    pub failed: u64,
    /// Runs that completed with `cancelled`.
    pub cancelled: u64,
    /// Currently active runs (queued, running, paused, or cancelling).
    pub active_runs: u64,
    /// Percentage of finished runs that succeeded (`0.0`–`100.0`; `100.0` when none finished).
    pub success_rate: f64,
    /// Median (p50) run duration in milliseconds across finished runs with a duration.
    pub p50_duration_ms: u64,
    /// 95th percentile (p95) run duration in milliseconds across finished runs with a duration.
    pub p95_duration_ms: u64,
    /// Number of alert events triggered within the lookback window.
    pub alert_count: u64,
}

/// Per-day run count and duration rollup for trend charts.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct DailyTrendPoint {
    /// Calendar date in UTC (`YYYY-MM-DD`).
    pub date: String,
    /// Total runs started on this date.
    pub total: u64,
    /// Succeeded runs started on this date.
    pub succeeded: u64,
    /// Failed or errored runs started on this date.
    pub failed: u64,
    /// Mean duration in milliseconds for runs with recorded duration on this date.
    pub avg_duration_ms: u64,
    /// 95th percentile duration in milliseconds for runs with recorded duration on this date.
    pub p95_duration_ms: u64,
}

/// Aggregated failure metrics for a single pipeline or workflow definition.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct TopFailure {
    /// Definition name.
    pub name: String,
    /// `"pipeline"` or `"workflow"`.
    pub kind: String,
    /// Number of failed/errored runs within the window.
    pub failures: u64,
    /// Total runs of this definition within the window.
    pub total: u64,
    /// Failure rate percentage (`0.0`–`100.0`).
    pub error_rate: f64,
    /// Timestamp of the most recent failed run (RFC 3339 UTC).
    pub last_failed_at: String,
    /// Run ID of the most recent failed run.
    pub last_run_id: String,
    /// Error message from the most recent failed run, if available.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
}

/// Full operations dashboard summary returned by `GET /api/v1/ops/summary`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct OpsSummary {
    /// Effective lookback window in days (clamped to `1..=90`).
    pub days: u32,
    /// SLA KPIs across the window.
    pub sla: OpsSla,
    /// Daily trend buckets in chronological order (oldest to today UTC).
    pub daily_trends: Vec<DailyTrendPoint>,
    /// Definitions with the highest failure counts in the window.
    pub top_failures: Vec<TopFailure>,
    /// Most recent alert events (newest first, up to 20).
    pub recent_alerts: Vec<AlertEvent>,
}

/// Returns the `/ops` routes for mounting under `/api/v1`.
pub fn routes(runs: Arc<Runs>, alerts: Arc<AlertStore>) -> OpenApiRouter {
    let state = OpsState { runs, alerts };
    OpenApiRouter::new()
        .routes(routes!(summary))
        .with_state(state)
}

/// `GET /api/v1/ops/summary` — SLA KPIs, daily duration trends, top failing
/// definitions, and recent alert events.
#[utoipa::path(
    get,
    path = "/ops/summary",
    tag = "ops",
    params(OpsQuery),
    responses(
        (status = 200, description = "Operations dashboard summary", body = OpsSummary),
    )
)]
async fn summary(State(st): State<OpsState>, Query(query): Query<OpsQuery>) -> Json<OpsSummary> {
    let days = query.days.unwrap_or(DEFAULT_DAYS).clamp(MIN_DAYS, MAX_DAYS);
    let all_runs = st.runs.list();
    let active_runs = st.runs.going().len() as u64;
    let recent_alerts = st.alerts.list_events(MAX_RECENT_ALERTS).unwrap_or_default();
    let runs_ref = Arc::clone(&st.runs);

    let result = compute_summary(
        Utc::now(),
        days,
        &all_runs,
        active_runs,
        recent_alerts,
        |run_id| lookup_run_error(&runs_ref, run_id),
    );
    Json(result)
}

/// Looks up the recorded error message for a run ID, if available.
fn lookup_run_error(runs: &Runs, run_id: &str) -> Option<String> {
    match runs.find(run_id)? {
        Found::Live(r) => crate::runs::detail(&r).error,
        Found::Stored(v) => v.get("error").and_then(|e| e.as_str()).map(String::from),
    }
}

/// Per-day accumulator used while building [`DailyTrendPoint`] entries.
#[derive(Default)]
struct DayBucket {
    /// Total runs started on this day.
    total: u64,
    /// Succeeded runs started on this day.
    succeeded: u64,
    /// Failed/errored runs started on this day.
    failed: u64,
    /// Recorded durations in milliseconds.
    durations: Vec<u64>,
}

/// Per-definition failure accumulator used while building [`TopFailure`] rows.
struct DefStats {
    /// `"pipeline"` or `"workflow"`.
    kind: String,
    /// Total runs in the window.
    total: u64,
    /// Failed/errored runs in the window.
    failures: u64,
    /// Timestamp of the newest failed run seen.
    last_failed_at: Option<String>,
    /// Run ID of the newest failed run seen.
    last_run_id: Option<String>,
}

/// Computes an [`OpsSummary`] from run summaries, active run count, and alert events.
///
/// Kept pure so SLA percentiles, daily bucketing, and top-failure ranking can be
/// exhaustively unit-tested without wall-clock flakiness.
pub(crate) fn compute_summary(
    now: DateTime<Utc>,
    days: u32,
    runs: &[Summary],
    active_runs: u64,
    recent_alerts: Vec<AlertEvent>,
    error_lookup: impl Fn(&str) -> Option<String>,
) -> OpsSummary {
    let days = days.clamp(MIN_DAYS, MAX_DAYS);
    let today = now.date_naive();
    let start_date = today - Duration::days(i64::from(days) - 1);

    // Pre-seed every calendar day in the window so the chart X-axis has no gaps.
    let mut daily: BTreeMap<NaiveDate, DayBucket> = BTreeMap::new();
    for offset in 0..days {
        daily.insert(
            start_date + Duration::days(i64::from(offset)),
            DayBucket::default(),
        );
    }

    let mut total_runs: u64 = 0;
    let mut succeeded: u64 = 0;
    let mut failed: u64 = 0;
    let mut cancelled: u64 = 0;
    let mut all_durations: Vec<u64> = Vec::new();
    let mut by_def: HashMap<String, DefStats> = HashMap::new();

    for run in runs {
        let Some(started_date) = parse_utc_date(&run.started_at) else {
            continue;
        };
        if started_date < start_date || started_date > today {
            continue;
        }

        total_runs += 1;
        let is_succeeded = run.status == "succeeded";
        let is_failed = run.status == "failed" || run.status == "error";
        let is_cancelled = run.status == "cancelled";

        if is_succeeded {
            succeeded += 1;
        } else if is_failed {
            failed += 1;
        } else if is_cancelled {
            cancelled += 1;
        }

        if let Some(ms) = run.duration_ms {
            all_durations.push(ms);
        }

        if let Some(bucket) = daily.get_mut(&started_date) {
            bucket.total += 1;
            if is_succeeded {
                bucket.succeeded += 1;
            } else if is_failed {
                bucket.failed += 1;
            }
            if let Some(ms) = run.duration_ms {
                bucket.durations.push(ms);
            }
        }

        let entry = by_def.entry(run.name.clone()).or_insert_with(|| DefStats {
            kind: run.kind.clone(),
            total: 0,
            failures: 0,
            last_failed_at: None,
            last_run_id: None,
        });
        entry.total += 1;
        if is_failed {
            entry.failures += 1;
            let ts = run.finished_at.as_ref().unwrap_or(&run.started_at);
            let is_newer = entry
                .last_failed_at
                .as_ref()
                .is_none_or(|prev| ts.as_str() > prev.as_str());
            if is_newer {
                entry.last_failed_at = Some(ts.clone());
                entry.last_run_id = Some(run.run_id.clone());
            }
        }
    }

    let finished = succeeded + failed + cancelled;
    let success_rate = if finished == 0 {
        100.0
    } else {
        round2((succeeded as f64 / finished as f64) * 100.0)
    };

    all_durations.sort_unstable();
    let p50_duration_ms = percentile(&all_durations, 50);
    let p95_duration_ms = percentile(&all_durations, 95);

    let alert_count = recent_alerts
        .iter()
        .filter(|e| parse_utc_date(&e.triggered_at).is_some_and(|d| d >= start_date && d <= today))
        .count() as u64;

    let daily_trends = daily
        .into_iter()
        .map(|(date, mut bucket)| {
            bucket.durations.sort_unstable();
            let avg_duration_ms = if bucket.durations.is_empty() {
                0
            } else {
                let sum: u128 = bucket.durations.iter().map(|&v| u128::from(v)).sum();
                (sum / bucket.durations.len() as u128) as u64
            };
            let p95 = percentile(&bucket.durations, 95);
            DailyTrendPoint {
                date: date.format("%Y-%m-%d").to_string(),
                total: bucket.total,
                succeeded: bucket.succeeded,
                failed: bucket.failed,
                avg_duration_ms,
                p95_duration_ms: p95,
            }
        })
        .collect();

    let mut top_failures: Vec<TopFailure> = by_def
        .into_iter()
        .filter(|(_, stats)| stats.failures > 0)
        .map(|(name, stats)| {
            let error_rate = round2((stats.failures as f64 / stats.total.max(1) as f64) * 100.0);
            TopFailure {
                name,
                kind: stats.kind,
                failures: stats.failures,
                total: stats.total,
                error_rate,
                last_failed_at: stats.last_failed_at.unwrap_or_default(),
                last_run_id: stats.last_run_id.unwrap_or_default(),
                last_error: None,
            }
        })
        .collect();

    top_failures.sort_by(|a, b| {
        b.failures
            .cmp(&a.failures)
            .then_with(|| b.error_rate.total_cmp(&a.error_rate))
            .then_with(|| a.name.cmp(&b.name))
    });
    top_failures.truncate(MAX_TOP_FAILURES);

    for item in &mut top_failures {
        if !item.last_run_id.is_empty() {
            item.last_error = error_lookup(&item.last_run_id);
        }
    }

    OpsSummary {
        days,
        sla: OpsSla {
            total_runs,
            succeeded,
            failed,
            cancelled,
            active_runs,
            success_rate,
            p50_duration_ms,
            p95_duration_ms,
            alert_count,
        },
        daily_trends,
        top_failures,
        recent_alerts,
    }
}

/// Parses an RFC 3339 timestamp string into its UTC calendar date.
fn parse_utc_date(ts: &str) -> Option<NaiveDate> {
    DateTime::parse_from_rfc3339(ts)
        .ok()
        .map(|dt| dt.with_timezone(&Utc).date_naive())
}

/// Computes the nearest-rank percentile (`p` in `0..=100`) on a pre-sorted slice.
fn percentile(sorted: &[u64], p: usize) -> u64 {
    if sorted.is_empty() {
        return 0;
    }
    let idx = (sorted.len() * p).div_ceil(100).saturating_sub(1);
    sorted[idx.min(sorted.len() - 1)]
}

/// Rounds a floating-point percentage to 2 decimal places.
fn round2(val: f64) -> f64 {
    (val * 100.0).round() / 100.0
}

#[cfg(test)]
mod tests;
