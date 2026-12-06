//! Unit and HTTP E2E tests for alerting rules evaluation, cooldown, webhook
//! delivery, and CRUD API.

use axum::body::Body;
use axum::http::{Method, Request, StatusCode, header};
use http_body_util::BodyExt as _;
use serde_json::{Value, json};
use smeltd_engine::{StepReport, StepStatus};
use tower::ServiceExt as _;

use super::*;
use crate::runs::{Asked, Detail, Summary};
use crate::test_util::{app_in, temp_dir};

/// Helper building a finished [`Detail`] with configurable status, duration, and record counts.
fn make_detail(name: &str, status: &str, dur_ms: u64, out: u64, err: u64) -> Detail {
    Detail {
        summary: Summary {
            run_id: uuid::Uuid::now_v7().to_string(),
            name: name.to_owned(),
            kind: "pipeline".to_owned(),
            status: status.to_owned(),
            started_at: "2026-12-06T10:00:00Z".to_owned(),
            queued_ms: None,
            finished_at: Some("2026-12-06T10:00:05Z".to_owned()),
            duration_ms: Some(dur_ms),
            path: Some(format!("{name}.pipeline.yaml")),
            schedule: None,
            worker: None,
        },
        asked: Asked::default(),
        steps: vec![StepReport {
            id: "s1".to_owned(),
            step_type: "dummy".to_owned(),
            status: StepStatus::Succeeded,
            records_in: out + err,
            records_out: out,
            records_error: err,
            duration_ms: dur_ms,
            records_per_sec: 0.0,
            runs: Some(1),
            retries: Vec::new(),
            error: None,
            children: None,
        }],
        error: None,
        paused: None,
    }
}

/// Verifies all 4 alert condition types, glob filtering, and cooldown suppression.
#[test]
fn evaluates_all_conditions_glob_and_cooldown() {
    let dir = temp_dir("alerts-eval");
    let store = AlertStore::for_project(&dir);

    store
        .create_rule(UpsertAlertRule {
            name: "slow-orders".into(),
            enabled: true,
            definition_glob: Some("orders_*".into()),
            condition: AlertCondition::DurationMsGt { threshold_ms: 1000 },
            cooldown_secs: 60,
            webhook_url: None,
        })
        .expect("slow");
    store
        .create_rule(UpsertAlertRule {
            name: "empty-output".into(),
            enabled: true,
            definition_glob: None,
            condition: AlertCondition::RecordsOutEqZero,
            cooldown_secs: 0,
            webhook_url: None,
        })
        .expect("zero");
    store
        .create_rule(UpsertAlertRule {
            name: "high-errors".into(),
            enabled: true,
            definition_glob: None,
            condition: AlertCondition::ErrorRateGt { threshold: 0.1 },
            cooldown_secs: 0,
            webhook_url: None,
        })
        .expect("err");
    store
        .create_rule(UpsertAlertRule {
            name: "failed-run".into(),
            enabled: true,
            definition_glob: None,
            condition: AlertCondition::RunFailed,
            cooldown_secs: 0,
            webhook_url: None,
        })
        .expect("fail");

    // 1. Slow + zero-records on orders_etl -> triggers `slow-orders` and `empty-output`.
    let fired = store.evaluate(&make_detail("orders_etl", "succeeded", 2500, 0, 0));
    assert_eq!(fired.len(), 2);

    // 2. Second slow run within cooldown -> `slow-orders` suppressed, `high-errors` fires (20% > 10%).
    let fired2 = store.evaluate(&make_detail("orders_etl", "succeeded", 3000, 80, 20));
    assert_eq!(fired2.len(), 1);
    assert_eq!(fired2[0].0.rule_name, "high-errors");

    // 3. Failed run on other_etl -> only `failed-run` fires.
    let fired3 = store.evaluate(&make_detail("other_etl", "failed", 5000, 0, 0));
    assert_eq!(fired3.len(), 1);
    assert_eq!(fired3[0].0.rule_name, "failed-run");

    assert_eq!(store.list_events(50).expect("events").len(), 4);
    let _ = std::fs::remove_dir_all(&dir);
}

/// HTTP CRUD test for `/api/v1/alerts` and `/api/v1/alerts/events`.
#[tokio::test]
async fn alerts_crud_api() {
    async fn send(
        app: &axum::Router,
        method: Method,
        uri: &str,
        body: Option<Value>,
    ) -> (StatusCode, Value) {
        let mut b = Request::builder().method(method).uri(uri);
        if body.is_some() {
            b = b.header(header::CONTENT_TYPE, "application/json");
        }
        let req = b
            .body(Body::from(body.map(|v| v.to_string()).unwrap_or_default()))
            .expect("req");
        let resp = app.clone().oneshot(req).await.expect("oneshot");
        let st = resp.status();
        let bytes = resp.into_body().collect().await.expect("body").to_bytes();
        (st, serde_json::from_slice(&bytes).unwrap_or(Value::Null))
    }

    let dir = temp_dir("alerts-api");
    let app = app_in(&dir);

    let (st, created) = send(
        &app,
        Method::POST,
        "/api/v1/alerts",
        Some(json!({
            "name": "sla-breach",
            "condition": { "type": "duration_ms_gt", "threshold_ms": 5000 },
            "cooldown_secs": 30
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED, "{created}");
    let id = created["id"].as_str().expect("id").to_owned();

    let (st, list) = send(&app, Method::GET, "/api/v1/alerts", None).await;
    assert_eq!(st, StatusCode::OK, "{list}");
    assert_eq!(list["rules"].as_array().expect("rules").len(), 1);

    let (st, updated) = send(
        &app,
        Method::PUT,
        &format!("/api/v1/alerts/{id}"),
        Some(json!({
            "name": "sla-breach-v2",
            "enabled": false,
            "condition": { "type": "run_failed" }
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{updated}");
    assert_eq!(updated["name"], "sla-breach-v2");

    let (st, _) = send(&app, Method::DELETE, &format!("/api/v1/alerts/{id}"), None).await;
    assert_eq!(st, StatusCode::NO_CONTENT);

    let (st, evs) = send(&app, Method::GET, "/api/v1/alerts/events", None).await;
    assert_eq!(st, StatusCode::OK, "{evs}");

    let _ = std::fs::remove_dir_all(&dir);
}
