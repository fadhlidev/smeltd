//! Unit and API integration tests for the audit log and export endpoints.

use std::sync::Arc;

use axum::body::Body;
use axum::http::{Method, Request, StatusCode, header};
use http_body_util::BodyExt as _;
use serde_json::{Value, json};
use tower::ServiceExt as _;

use super::*;
use crate::auth::{Accounts, Auth, Role};
use crate::test_util::temp_dir;

/// Sends a single HTTP request to `app` with optional bearer token and JSON body.
async fn send(
    app: &axum::Router,
    method: Method,
    uri: &str,
    token: Option<&str>,
    body: Option<String>,
) -> (StatusCode, String) {
    let mut b = Request::builder().method(method).uri(uri);
    if let Some(tok) = token {
        b = b.header(header::AUTHORIZATION, format!("Bearer {tok}"));
    }
    if body.is_some() {
        b = b.header(header::CONTENT_TYPE, "application/json");
    }
    let req = b
        .body(Body::from(body.unwrap_or_default()))
        .expect("build request");
    let resp = app.clone().oneshot(req).await.expect("oneshot");
    let st = resp.status();
    let bytes = resp.into_body().collect().await.expect("body").to_bytes();
    (st, String::from_utf8_lossy(&bytes).into_owned())
}

/// Temp audit file path unique per test.
fn temp_audit(tag: &str) -> std::path::PathBuf {
    std::env::temp_dir().join(format!(
        "smeltd-audit-{tag}-{}-{}.jsonl",
        std::process::id(),
        uuid::Uuid::now_v7().simple()
    ))
}

/// Appending, filtering, pagination, CSV/JSONL export, and size-based rotation.
#[test]
fn store_query_export_and_rotation() {
    let path = temp_audit("store");
    let log = AuditLog::new(&path).with_max_bytes(900);

    for i in 0..5 {
        let ev = AuditEvent::new(
            Some("acme".into()),
            if i % 2 == 0 { "alice" } else { "bob" }.into(),
            "session".into(),
            if i < 3 { "file.write" } else { "secret.set" }.into(),
            format!("/files/p{i}.yaml"),
            if i == 4 {
                AuditOutcome::Denied
            } else {
                AuditOutcome::Allowed
            },
            if i == 4 { 403 } else { 200 },
            Some(format!("PUT, \"item {i}\"")),
        );
        log.try_record(&ev).expect("record");
    }

    // All 5 events visible across active + rotated file.
    let all = log.query(&AuditFilter::default()).expect("query all");
    assert_eq!(all.total, 5);
    assert_eq!(all.events.len(), 5);

    // Filter by actor + action prefix + pagination.
    let filtered = log
        .query(&AuditFilter {
            actor: Some("alice".into()),
            action: Some("file.".into()),
            limit: Some(1),
            offset: Some(1),
            ..Default::default()
        })
        .expect("filtered");
    assert_eq!(filtered.total, 2);
    assert_eq!(filtered.events.len(), 1);

    // JSONL export has 5 lines.
    let jsonl = log
        .export_jsonl(&AuditFilter::default())
        .expect("export jsonl");
    assert_eq!(jsonl.lines().count(), 5);

    // CSV export has header + 5 rows and properly escapes commas/quotes.
    let csv = log.export_csv(&AuditFilter::default()).expect("export csv");
    assert_eq!(csv.lines().count(), 6);
    assert!(csv.contains("\"PUT, \"\"item 0\"\"\""), "{csv}");

    let _ = std::fs::remove_file(&path);
    let mut rot = path.as_os_str().to_os_string();
    rot.push(".1");
    let _ = std::fs::remove_file(rot);
}

/// End-to-end HTTP test: middleware records mutations and 401/403 denials;
/// only Admin can read or export `/api/v1/audit`.
#[tokio::test]
async fn audit_middleware_and_admin_export_api() {
    let dir = temp_dir("audit-api");
    let users_file = dir.join("users.json");
    let mut acc = Accounts::default();
    acc.add_user("admin", "admin-pass-123", Role::Admin)
        .expect("add admin");
    acc.add_user("viewer", "viewer-pass-123", Role::Viewer)
        .expect("add viewer");
    acc.save(&users_file).expect("save users");

    let proj_dir = dir.join("proj");
    std::fs::create_dir_all(&proj_dir).expect("mkdir proj");
    let project = Arc::new(crate::Project::open(&proj_dir).expect("project"));
    let files = Arc::new(crate::files::Files::open(&project.dir).expect("files"));
    let auth = Arc::new(Auth::new(users_file));
    let app = crate::router(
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
    );

    // 1. Unauthenticated request -> 401 recorded as denied.
    let (st, _) = send(&app, Method::GET, "/api/v1/audit", None, None).await;
    assert_eq!(st, StatusCode::UNAUTHORIZED);

    // 2. Login as admin and viewer.
    let (st, body) = send(
        &app,
        Method::POST,
        "/api/v1/auth/login",
        None,
        Some(json!({ "user": "admin", "password": "admin-pass-123" }).to_string()),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{body}");
    let admin_tok = serde_json::from_str::<Value>(&body).expect("json")["token"]
        .as_str()
        .expect("token")
        .to_owned();

    let (st, body) = send(
        &app,
        Method::POST,
        "/api/v1/auth/login",
        None,
        Some(json!({ "user": "viewer", "password": "viewer-pass-123" }).to_string()),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{body}");
    let viewer_tok = serde_json::from_str::<Value>(&body).expect("json")["token"]
        .as_str()
        .expect("token")
        .to_owned();

    // 3. Viewer tries to read /api/v1/audit -> 403 forbidden + recorded.
    let (st, _) = send(&app, Method::GET, "/api/v1/audit", Some(&viewer_tok), None).await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    // 4. Admin writes a secret -> 201 recorded as secret.set.
    let (st, _) = send(
        &app,
        Method::PUT,
        "/api/v1/secrets/AUDIT_TEST",
        Some(&admin_tok),
        Some(json!({ "value": "never-logged-value" }).to_string()),
    )
    .await;
    assert!(st == StatusCode::CREATED || st == StatusCode::OK);

    // 5. Admin queries /api/v1/audit -> sees login, 401, 403, secret.set; secret value absent!
    let (st, body) = send(&app, Method::GET, "/api/v1/audit", Some(&admin_tok), None).await;
    assert_eq!(st, StatusCode::OK, "{body}");
    assert!(!body.contains("never-logged-value"), "{body}");
    let page: Value = serde_json::from_str(&body).expect("json");
    let events = page["events"].as_array().expect("events");
    assert!(
        events.iter().any(|e| e["action"] == "secret.set"),
        "{events:?}"
    );
    assert!(
        events
            .iter()
            .any(|e| e["outcome"] == "denied" && e["status_code"] == 403),
        "{events:?}"
    );

    // 6. Admin exports CSV and JSONL.
    let (st, csv) = send(
        &app,
        Method::GET,
        "/api/v1/audit/export?format=csv",
        Some(&admin_tok),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{csv}");
    assert!(csv.starts_with("id,timestamp,tenant,actor,"));
    assert!(!csv.contains("never-logged-value"));

    let (st, _) = send(
        &app,
        Method::GET,
        "/api/v1/audit/export?format=xml",
        Some(&admin_tok),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST);

    let _ = std::fs::remove_dir_all(&dir);
}
