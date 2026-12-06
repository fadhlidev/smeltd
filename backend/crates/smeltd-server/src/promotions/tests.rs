//! Unit and HTTP E2E tests for versioned releases and `dev -> staging -> prod` promotion.

use axum::body::Body;
use axum::http::{Method, Request, StatusCode, header};
use http_body_util::BodyExt as _;
use serde_json::{Value, json};
use tower::ServiceExt as _;

use super::*;
use crate::test_util::{PIPELINE, app_in, temp_dir};

/// Sends an HTTP request with optional JSON body to `app`.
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
        .expect("request");
    let resp = app.clone().oneshot(req).await.expect("oneshot");
    let st = resp.status();
    let bytes = resp.into_body().collect().await.expect("body").to_bytes();
    (st, serde_json::from_slice(&bytes).unwrap_or(Value::Null))
}

/// Validates version rules and stage transition matrix.
#[test]
fn stage_transitions_and_version_validation() {
    assert!(is_valid_version("1.0.0"));
    assert!(is_valid_version("v2.3.4-rc1"));
    assert!(!is_valid_version(""));
    assert!(!is_valid_version("../bad"));
    assert!(Stage::Dev.can_promote_to(Stage::Staging));
    assert!(Stage::Staging.can_promote_to(Stage::Prod));
    assert!(!Stage::Dev.can_promote_to(Stage::Prod));
    assert!(!Stage::Prod.can_promote_to(Stage::Dev));
}

/// Full HTTP lifecycle E2E: cut `1.0.0` in `dev`, reject `dev -> prod`,
/// promote `dev -> staging`, then promote `staging -> prod` with env overrides.
#[tokio::test]
async fn release_and_promotion_lifecycle_e2e() {
    let dir = temp_dir("promo-e2e");
    std::fs::write(dir.join("etl.pipeline.yaml"), PIPELINE).expect("write");
    let app = app_in(&dir);

    // 1. Cut release 1.0.0 in dev with staging/prod env overrides.
    let (st, rel) = send(
        &app,
        Method::POST,
        "/api/v1/releases",
        Some(json!({
            "version": "1.0.0",
            "notes": "Initial release",
            "env_overrides": {
                "staging": { "DB_HOST": "stg.internal" },
                "prod": { "DB_HOST": "prod.internal" }
            }
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED, "{rel}");
    assert_eq!(rel["version"], "1.0.0");

    // 2. Direct dev -> prod jump is rejected (400).
    let (st, _) = send(
        &app,
        Method::POST,
        "/api/v1/promotions",
        Some(json!({
            "version": "1.0.0",
            "from_stage": "dev",
            "to_stage": "prod"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST);

    // 3. Promote dev -> staging -> applies env/staging.yaml.
    let (st, ev1) = send(
        &app,
        Method::POST,
        "/api/v1/promotions",
        Some(json!({
            "version": "1.0.0",
            "from_stage": "dev",
            "to_stage": "staging"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{ev1}");
    assert_eq!(ev1["env_applied"], "staging");
    assert!(
        std::fs::read_to_string(dir.join("env/staging.yaml"))
            .expect("stg env")
            .contains("stg.internal")
    );

    // 4. Promote staging -> prod -> applies env/prod.yaml + extra override.
    let (st, ev2) = send(
        &app,
        Method::POST,
        "/api/v1/promotions",
        Some(json!({
            "version": "1.0.0",
            "from_stage": "staging",
            "to_stage": "prod",
            "env_overrides": { "WORKERS": 8 }
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{ev2}");
    let prod_env = std::fs::read_to_string(dir.join("env/prod.yaml")).expect("prod env");
    assert!(prod_env.contains("prod.internal"), "{prod_env}");
    assert!(prod_env.contains("WORKERS: 8"), "{prod_env}");

    // 5. GET /api/v1/releases shows active stages & 2 promotion events.
    let (st, overview) = send(&app, Method::GET, "/api/v1/releases", None).await;
    assert_eq!(st, StatusCode::OK, "{overview}");
    assert_eq!(overview["stages"]["dev"], "1.0.0");
    assert_eq!(overview["stages"]["staging"], "1.0.0");
    assert_eq!(overview["stages"]["prod"], "1.0.0");
    assert_eq!(overview["history"].as_array().expect("hist").len(), 2);

    let _ = std::fs::remove_dir_all(&dir);
}
