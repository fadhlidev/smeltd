//! Unit and HTTP integration tests for the operations dashboard endpoint.

use std::sync::Arc;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use chrono::{TimeZone, Utc};
use http_body_util::BodyExt;
use tower::ServiceExt;

use crate::alerts::{AlertEvent, AlertStore};
use crate::runs::{Runs, Summary};

use super::{OpsSummary, compute_summary, routes};

/// Builds a synthetic [`Summary`] for pure aggregation tests.
fn fake_run(
    run_id: &str,
    name: &str,
    kind: &str,
    status: &str,
    started_at: &str,
    duration_ms: Option<u64>,
) -> Summary {
    Summary {
        run_id: run_id.to_string(),
        name: name.to_string(),
        kind: kind.to_string(),
        status: status.to_string(),
        started_at: started_at.to_string(),
        queued_ms: None,
        finished_at: duration_ms.map(|_| started_at.to_string()),
        duration_ms,
        path: None,
        schedule: None,
        worker: None,
    }
}

/// Builds a synthetic [`AlertEvent`] for aggregation tests.
fn fake_alert(rule_id: &str, run_id: &str, triggered_at: &str) -> AlertEvent {
    AlertEvent {
        id: format!("evt-{rule_id}"),
        rule_id: rule_id.to_string(),
        rule_name: "Slow run".to_string(),
        run_id: run_id.to_string(),
        definition_name: "orders_etl".to_string(),
        triggered_at: triggered_at.to_string(),
        message: "duration exceeded threshold".to_string(),
    }
}

#[test]
fn empty_runs_produce_full_window_and_100_percent_sla() {
    let now = Utc.with_ymd_and_hms(2026, 12, 6, 12, 0, 0).unwrap();
    let out = compute_summary(now, 7, &[], 0, vec![], |_| None);

    assert_eq!(out.days, 7);
    assert_eq!(out.sla.total_runs, 0);
    assert_eq!(out.sla.succeeded, 0);
    assert_eq!(out.sla.failed, 0);
    assert_eq!(out.sla.cancelled, 0);
    assert_eq!(out.sla.active_runs, 0);
    assert!((out.sla.success_rate - 100.0).abs() < f64::EPSILON);
    assert_eq!(out.sla.p50_duration_ms, 0);
    assert_eq!(out.sla.p95_duration_ms, 0);
    assert_eq!(out.sla.alert_count, 0);
    assert_eq!(out.daily_trends.len(), 7);
    assert_eq!(
        out.daily_trends.first().expect("first day").date,
        "2026-11-30"
    );
    assert_eq!(
        out.daily_trends.last().expect("last day").date,
        "2026-12-06"
    );
    assert!(out.top_failures.is_empty());
}

#[test]
fn days_parameter_is_clamped_to_1_through_90() {
    let now = Utc.with_ymd_and_hms(2026, 12, 6, 12, 0, 0).unwrap();
    let low = compute_summary(now, 0, &[], 0, vec![], |_| None);
    assert_eq!(low.days, 1);
    assert_eq!(low.daily_trends.len(), 1);

    let high = compute_summary(now, 365, &[], 0, vec![], |_| None);
    assert_eq!(high.days, 90);
    assert_eq!(high.daily_trends.len(), 90);
}

#[test]
fn aggregates_sla_percentiles_daily_trends_and_top_failures() {
    let now = Utc.with_ymd_and_hms(2026, 12, 6, 18, 0, 0).unwrap();
    let runs = vec![
        // Outside 3-day window (Dec 3) — must be excluded.
        fake_run(
            "r0",
            "old_job",
            "pipeline",
            "failed",
            "2026-12-03T10:00:00Z",
            Some(500),
        ),
        // Day 1 (Dec 4): 2 succeeded
        fake_run(
            "r1",
            "orders",
            "pipeline",
            "succeeded",
            "2026-12-04T08:00:00Z",
            Some(100),
        ),
        fake_run(
            "r2",
            "orders",
            "pipeline",
            "succeeded",
            "2026-12-04T09:00:00Z",
            Some(300),
        ),
        // Day 2 (Dec 5): 1 failed, 1 error, 1 cancelled
        fake_run(
            "r3",
            "billing",
            "pipeline",
            "failed",
            "2026-12-05T10:00:00Z",
            Some(500),
        ),
        fake_run(
            "r4",
            "billing",
            "pipeline",
            "error",
            "2026-12-05T11:00:00Z",
            Some(700),
        ),
        fake_run(
            "r5",
            "sync",
            "workflow",
            "cancelled",
            "2026-12-05T12:00:00Z",
            Some(200),
        ),
        // Day 3 (Dec 6): 1 succeeded, 1 failed, 1 still running (no duration)
        fake_run(
            "r6",
            "orders",
            "pipeline",
            "succeeded",
            "2026-12-06T01:00:00Z",
            Some(900),
        ),
        fake_run(
            "r7",
            "orders",
            "pipeline",
            "failed",
            "2026-12-06T02:00:00Z",
            Some(1000),
        ),
        fake_run(
            "r8",
            "orders",
            "pipeline",
            "running",
            "2026-12-06T03:00:00Z",
            None,
        ),
        // Invalid timestamp — safely skipped
        fake_run(
            "r9",
            "bad_ts",
            "pipeline",
            "failed",
            "not-a-timestamp",
            Some(50),
        ),
    ];
    let alerts = vec![
        fake_alert("a1", "r7", "2026-12-06T02:01:00Z"),
        fake_alert("a2", "r0", "2026-12-03T10:01:00Z"), // outside 3-day window
    ];

    let out = compute_summary(now, 3, &runs, 1, alerts, |id| match id {
        "r4" => Some("connection timeout".to_string()),
        "r7" => Some("schema mismatch".to_string()),
        _ => None,
    });

    assert_eq!(out.days, 3);
    assert_eq!(out.sla.total_runs, 8);
    assert_eq!(out.sla.succeeded, 3);
    assert_eq!(out.sla.failed, 3);
    assert_eq!(out.sla.cancelled, 1);
    assert_eq!(out.sla.active_runs, 1);
    // 3 succeeded / 7 finished = 42.86%
    assert!((out.sla.success_rate - 42.86).abs() < 0.01);
    // Sorted durations: [100, 200, 300, 500, 700, 900, 1000] (len 7)
    // p50 -> index ceil(3.5)-1 = 3 -> 500; p95 -> index ceil(6.65)-1 = 6 -> 1000
    assert_eq!(out.sla.p50_duration_ms, 500);
    assert_eq!(out.sla.p95_duration_ms, 1000);
    assert_eq!(out.sla.alert_count, 1);

    // Daily trends: Dec 4, Dec 5, Dec 6
    assert_eq!(out.daily_trends.len(), 3);
    assert_eq!(out.daily_trends[0].date, "2026-12-04");
    assert_eq!(out.daily_trends[0].total, 2);
    assert_eq!(out.daily_trends[0].succeeded, 2);
    assert_eq!(out.daily_trends[0].avg_duration_ms, 200);

    assert_eq!(out.daily_trends[1].date, "2026-12-05");
    assert_eq!(out.daily_trends[1].failed, 2);

    assert_eq!(out.daily_trends[2].date, "2026-12-06");
    assert_eq!(out.daily_trends[2].total, 3);
    assert_eq!(out.daily_trends[2].succeeded, 1);
    assert_eq!(out.daily_trends[2].failed, 1);

    // Top failures: billing (2 failures / 2 total = 100%) before orders (1 / 5 = 20%)
    assert_eq!(out.top_failures.len(), 2);
    assert_eq!(out.top_failures[0].name, "billing");
    assert_eq!(out.top_failures[0].failures, 2);
    assert_eq!(out.top_failures[0].total, 2);
    assert!((out.top_failures[0].error_rate - 100.0).abs() < f64::EPSILON);
    assert_eq!(out.top_failures[0].last_run_id, "r4");
    assert_eq!(
        out.top_failures[0].last_error.as_deref(),
        Some("connection timeout")
    );

    assert_eq!(out.top_failures[1].name, "orders");
    assert_eq!(out.top_failures[1].failures, 1);
    assert_eq!(out.top_failures[1].total, 5);
    assert!((out.top_failures[1].error_rate - 20.0).abs() < f64::EPSILON);
    assert_eq!(
        out.top_failures[1].last_error.as_deref(),
        Some("schema mismatch")
    );
}

#[tokio::test]
async fn http_summary_endpoint_returns_200_with_default_and_custom_days() {
    let dir = std::env::temp_dir().join(format!("smeltd-ops-test-{}", uuid::Uuid::now_v7()));
    std::fs::create_dir_all(&dir).expect("create temp dir");
    let runs = Arc::new(Runs::default());
    let alerts = Arc::new(AlertStore::for_project(&dir));
    let (app, _) = routes(runs, alerts).split_for_parts();

    // Default days=7
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/ops/summary")
                .body(Body::empty())
                .expect("build request"),
        )
        .await
        .expect("send request");
    assert_eq!(resp.status(), StatusCode::OK);
    let body = resp
        .into_body()
        .collect()
        .await
        .expect("collect body")
        .to_bytes();
    let summary: OpsSummary = serde_json::from_slice(&body).expect("parse OpsSummary");
    assert_eq!(summary.days, 7);
    assert_eq!(summary.daily_trends.len(), 7);

    // Custom days=14
    let resp = app
        .oneshot(
            Request::builder()
                .uri("/ops/summary?days=14")
                .body(Body::empty())
                .expect("build request"),
        )
        .await
        .expect("send request");
    assert_eq!(resp.status(), StatusCode::OK);
    let body = resp
        .into_body()
        .collect()
        .await
        .expect("collect body")
        .to_bytes();
    let summary: OpsSummary = serde_json::from_slice(&body).expect("parse OpsSummary");
    assert_eq!(summary.days, 14);
    assert_eq!(summary.daily_trends.len(), 14);

    let _ = std::fs::remove_dir_all(&dir);
}
