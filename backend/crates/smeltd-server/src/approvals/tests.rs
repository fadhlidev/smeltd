//! Full HTTP E2E tests for production approval gating on `prod` promotions
//! and `prod` schedules, including four-eyes self-approval rejection.

use std::sync::Arc;

use axum::body::Body;
use axum::http::{Method, Request, StatusCode, header};
use http_body_util::BodyExt as _;
use serde_json::{Value, json};
use tower::ServiceExt as _;

use super::*;
use crate::auth::{Accounts, Auth, Role};
use crate::test_util::{PIPELINE, temp_dir};

/// Sends an HTTP request with optional bearer token and JSON body.
async fn send(
    app: &axum::Router,
    method: Method,
    uri: &str,
    token: Option<&str>,
    body: Option<Value>,
) -> (StatusCode, Value) {
    let mut b = Request::builder().method(method).uri(uri);
    if let Some(tok) = token {
        b = b.header(header::AUTHORIZATION, format!("Bearer {tok}"));
    }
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

/// End-to-end test:
/// 1. Editor cuts `1.0.0`, promotes `dev -> staging` directly (200 OK).
/// 2. Editor requests `staging -> prod` -> 202 Accepted (`pending`); prod unchanged.
/// 3. Same-user Admin cannot self-approve (403 four-eyes); second Admin approves -> prod updated!
/// 4. Editor saves `env: prod` schedule -> 202 Accepted; rejected -> not saved;
///    second request approved -> `schedules/nightly.yaml` saved!
#[tokio::test]
async fn prod_promotion_and_schedule_approval_e2e() {
    let dir = temp_dir("approval-e2e");
    let proj_dir = dir.join("proj");
    std::fs::create_dir_all(proj_dir.join("env")).expect("mkdir");
    std::fs::write(proj_dir.join("etl.pipeline.yaml"), PIPELINE).expect("write pipeline");
    std::fs::write(proj_dir.join("env/prod.yaml"), "MODE: prod\n").expect("write prod env");

    let users_file = dir.join("users.json");
    let mut acc = Accounts::default();
    acc.add_user("admin1", "admin1-pass-123", Role::Admin)
        .expect("admin1");
    acc.add_user("admin2", "admin2-pass-123", Role::Admin)
        .expect("admin2");
    acc.add_user("editor", "editor-pass-123", Role::Editor)
        .expect("editor");
    acc.save(&users_file).expect("save users");

    let project = Arc::new(crate::Project::open(&proj_dir).expect("project"));
    let files = Arc::new(crate::files::Files::open(&project.dir).expect("files"));
    let auth = Arc::new(Auth::new(users_file));
    let approvals =
        Arc::new(ApprovalStore::for_project(&project.dir).with_require_prod_approval(true));
    let app = crate::router_with_options(
        smeltd_engine::secrets::StoreLocation {
            file: dir.join("secrets.json"),
            key_file: dir.join("master.key"),
            key: None,
        },
        project,
        files,
        "git".into(),
        Arc::default(),
        auth,
        crate::import::ImportLimits::default(),
        Arc::new(crate::tenants::TenantManager::disabled()),
        approvals,
    );

    let login = |u: &'static str, p: &'static str| {
        let app = app.clone();
        async move {
            let (st, b) = send(
                &app,
                Method::POST,
                "/api/v1/auth/login",
                None,
                Some(json!({ "user": u, "password": p })),
            )
            .await;
            assert_eq!(st, StatusCode::OK, "{b}");
            b["token"].as_str().expect("tok").to_owned()
        }
    };
    let admin1_tok = login("admin1", "admin1-pass-123").await;
    let admin2_tok = login("admin2", "admin2-pass-123").await;
    let editor_tok = login("editor", "editor-pass-123").await;

    // 1. Cut 1.0.0 and promote dev -> staging (no prod approval needed).
    let (st, _) = send(
        &app,
        Method::POST,
        "/api/v1/releases",
        Some(&editor_tok),
        Some(json!({ "version": "1.0.0", "notes": "v1" })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);

    let (st, _) = send(
        &app,
        Method::POST,
        "/api/v1/promotions",
        Some(&editor_tok),
        Some(json!({ "version": "1.0.0", "from_stage": "dev", "to_stage": "staging" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    // 2. admin1 requests staging -> prod -> 202 Accepted (pending approval!).
    let (st, pending) = send(
        &app,
        Method::POST,
        "/api/v1/promotions",
        Some(&admin1_tok),
        Some(json!({
            "version": "1.0.0",
            "from_stage": "staging",
            "to_stage": "prod",
            "env_overrides": { "RELEASE": "1.0.0" }
        })),
    )
    .await;
    assert_eq!(st, StatusCode::ACCEPTED, "{pending}");
    let promo_req_id = pending["id"].as_str().expect("id").to_owned();
    assert_eq!(pending["status"], "pending");

    // Prod stage is NOT updated yet!
    let (_, overview) = send(
        &app,
        Method::GET,
        "/api/v1/releases",
        Some(&admin1_tok),
        None,
    )
    .await;
    assert!(overview["stages"]["prod"].is_null());

    // 3. admin1 cannot self-approve -> 403 four-eyes rule!
    let (st, _) = send(
        &app,
        Method::POST,
        &format!("/api/v1/approvals/{promo_req_id}/approve"),
        Some(&admin1_tok),
        Some(json!({ "comment": "self" })),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    // 4. admin2 approves -> 200 OK and prod stage is now 1.0.0!
    let (st, approved) = send(
        &app,
        Method::POST,
        &format!("/api/v1/approvals/{promo_req_id}/approve"),
        Some(&admin2_tok),
        Some(json!({ "comment": "LGTM" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{approved}");
    assert_eq!(approved["status"], "approved");

    let (_, overview) = send(
        &app,
        Method::GET,
        "/api/v1/releases",
        Some(&admin2_tok),
        None,
    )
    .await;
    assert_eq!(overview["stages"]["prod"], "1.0.0");

    // 5. Editor submits a prod schedule -> 202 Accepted; admin1 rejects -> NOT saved!
    let sched = json!({
        "path": "etl.pipeline.yaml",
        "cron": "0 2 * * *",
        "env": "prod",
        "enabled": true
    });
    let (st, s_req1) = send(
        &app,
        Method::PUT,
        "/api/v1/schedules/nightly",
        Some(&editor_tok),
        Some(sched.clone()),
    )
    .await;
    assert_eq!(st, StatusCode::ACCEPTED, "{s_req1}");
    assert!(!proj_dir.join("schedules/nightly.yaml").exists());

    let s_id1 = s_req1["id"].as_str().expect("id");
    let (st, _) = send(
        &app,
        Method::POST,
        &format!("/api/v1/approvals/{s_id1}/reject"),
        Some(&admin1_tok),
        Some(json!({ "comment": "wait for freeze" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert!(!proj_dir.join("schedules/nightly.yaml").exists());

    // 6. Editor resubmits prod schedule -> admin1 approves -> schedules/nightly.yaml written!
    let (st, s_req2) = send(
        &app,
        Method::PUT,
        "/api/v1/schedules/nightly",
        Some(&editor_tok),
        Some(sched),
    )
    .await;
    assert_eq!(st, StatusCode::ACCEPTED, "{s_req2}");
    let s_id2 = s_req2["id"].as_str().expect("id");
    let (st, _) = send(
        &app,
        Method::POST,
        &format!("/api/v1/approvals/{s_id2}/approve"),
        Some(&admin1_tok),
        Some(json!({ "comment": "approved" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert!(proj_dir.join("schedules/nightly.yaml").exists());

    let _ = std::fs::remove_dir_all(&dir);
}
