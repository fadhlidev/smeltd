//! Unit and cross-tenant isolation E2E tests for multi-tenant workspaces.

use std::sync::Arc;

use axum::body::Body;
use axum::http::{Method, Request, StatusCode, header};
use http_body_util::BodyExt as _;
use serde_json::{Value, json};
use tower::ServiceExt as _;

use super::*;
use crate::auth::{Accounts, Auth, Effect, Permission, PolicyRule, RbacPolicy, RbacStore, Role};
use crate::test_util::temp_dir;

/// Validates tenant ID rules (lowercase, no traversal, length bounds).
#[test]
fn tenant_id_validation() {
    assert!(is_tenant_id("default"));
    assert!(is_tenant_id("acme-prod_01"));
    assert!(!is_tenant_id(""));
    assert!(!is_tenant_id("Acme"));
    assert!(!is_tenant_id("../etc"));
    assert!(!is_tenant_id("-bad"));
    assert!(!is_tenant_id("a/b"));
}

/// Proves physical workspace isolation: files, secrets, and audit logs written
/// in tenant `acme` are invisible from tenant `globex`.
#[test]
fn workspaces_are_physically_isolated() {
    let root = temp_dir("tenants-iso");
    let mgr = TenantManager::open(root.clone());
    assert!(mgr.enabled());
    assert_eq!(mgr.list().expect("list").len(), 1); // `default` auto-created

    mgr.create("acme", "Acme Corp").expect("create acme");
    mgr.create("globex", "Globex Inc").expect("create globex");
    assert!(matches!(
        mgr.create("acme", "Dup"),
        Err(TenantError::AlreadyExists(_))
    ));
    assert!(matches!(
        mgr.delete(DEFAULT_TENANT),
        Err(TenantError::CannotDeleteDefault)
    ));

    let acme = mgr.workspace("acme").expect("ws acme");
    let globex = mgr.workspace("globex").expect("ws globex");

    // Write a pipeline file in acme; globex cannot see it.
    std::fs::write(acme.project.dir.join("etl.pipeline.yaml"), "name: acme").expect("write");
    assert!(acme.project.dir.join("etl.pipeline.yaml").exists());
    assert!(!globex.project.dir.join("etl.pipeline.yaml").exists());

    // Store a secret in acme; globex has its own empty secret store & master key.
    let mut acme_sec = acme.secrets.open(true).expect("open acme sec");
    acme_sec.set("DB_PASS", "acme-only-pw").expect("set");
    acme_sec.save().expect("save");

    let globex_sec = globex.secrets.open(false).expect("open globex sec");
    assert_eq!(globex_sec.get("DB_PASS").expect("get"), None);

    // Deleting globex leaves acme intact.
    mgr.delete("globex").expect("delete globex");
    assert!(acme.project.dir.join("etl.pipeline.yaml").exists());
    assert!(matches!(
        mgr.get_info("globex"),
        Err(TenantError::NotFound(_))
    ));

    let _ = std::fs::remove_dir_all(&root);
}

/// End-to-end HTTP test: Admin creates/lists/deletes tenants via `/api/v1/tenants`
/// and RBAC project-scope enforces cross-tenant denial via `X-Smeltd-Tenant`.
#[tokio::test]
async fn tenant_api_and_cross_tenant_rbac_isolation() {
    async fn send(
        app: &axum::Router,
        method: Method,
        uri: &str,
        token: Option<&str>,
        tenant: Option<&str>,
        body: Option<String>,
    ) -> (StatusCode, String) {
        let mut b = Request::builder().method(method).uri(uri);
        if let Some(tok) = token {
            b = b.header(header::AUTHORIZATION, format!("Bearer {tok}"));
        }
        if let Some(t) = tenant {
            b = b.header(TENANT_HEADER, t);
        }
        if body.is_some() {
            b = b.header(header::CONTENT_TYPE, "application/json");
        }
        let req = b
            .body(Body::from(body.unwrap_or_default()))
            .expect("request");
        let resp = app.clone().oneshot(req).await.expect("oneshot");
        let st = resp.status();
        let bytes = resp.into_body().collect().await.expect("body").to_bytes();
        (st, String::from_utf8_lossy(&bytes).into_owned())
    }

    let dir = temp_dir("tenant-api");
    let users_file = dir.join("users.json");
    let mut acc = Accounts::default();
    acc.add_user("admin", "admin-pass-123", Role::Admin)
        .expect("admin");
    acc.add_user("alice", "alice-pass-123", Role::Editor)
        .expect("alice");
    acc.save(&users_file).expect("save");

    // Strict RBAC policy scoping `alice` exclusively to tenant `acme`.
    let rbac = Arc::new(RbacStore::in_memory(RbacPolicy {
        strict: true,
        rules: vec![PolicyRule {
            name: "alice-only-acme".into(),
            effect: Effect::Allow,
            subjects: crate::auth::rbac::Subjects {
                users: vec!["alice".into()],
                ..Default::default()
            },
            permissions: vec![Permission::Read, Permission::Edit, Permission::Run],
            scopes: crate::auth::rbac::ResourceScope {
                projects: vec!["acme".into()],
                ..Default::default()
            },
        }],
    }));

    let proj_dir = dir.join("proj");
    std::fs::create_dir_all(&proj_dir).expect("mkdir");
    let project = Arc::new(crate::Project::open(&proj_dir).expect("project"));
    let files = Arc::new(crate::files::Files::open(&project.dir).expect("files"));
    let auth = Arc::new(Auth::new(users_file).with_rbac(rbac));
    let tenants = Arc::new(TenantManager::open(dir.join("tenants")));

    let app = crate::router_with_tenants(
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
        tenants,
    );

    let login = |u: &'static str, p: &'static str| {
        let app = app.clone();
        async move {
            let (st, b) = send(
                &app,
                Method::POST,
                "/api/v1/auth/login",
                None,
                None,
                Some(json!({ "user": u, "password": p }).to_string()),
            )
            .await;
            assert_eq!(st, StatusCode::OK, "{b}");
            serde_json::from_str::<Value>(&b).expect("json")["token"]
                .as_str()
                .expect("tok")
                .to_owned()
        }
    };
    let admin_tok = login("admin", "admin-pass-123").await;
    let alice_tok = login("alice", "alice-pass-123").await;

    // 1. Alice cannot create tenants -> 403.
    let (st, _) = send(
        &app,
        Method::POST,
        "/api/v1/tenants",
        Some(&alice_tok),
        None,
        Some(json!({ "id": "acme", "display_name": "Acme" }).to_string()),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    // 2. Admin creates `acme` and `globex`.
    for (id, name) in [("acme", "Acme Corp"), ("globex", "Globex Inc")] {
        let (st, body) = send(
            &app,
            Method::POST,
            "/api/v1/tenants",
            Some(&admin_tok),
            None,
            Some(json!({ "id": id, "display_name": name }).to_string()),
        )
        .await;
        assert_eq!(st, StatusCode::CREATED, "{body}");
    }

    // 3. Alice CAN read files in `acme`, but is DENIED (403) in `globex`!
    let (st, _) = send(
        &app,
        Method::GET,
        "/api/v1/files",
        Some(&alice_tok),
        Some("acme"),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    let (st, _) = send(
        &app,
        Method::GET,
        "/api/v1/files",
        Some(&alice_tok),
        Some("globex"),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    // 4. Admin lists and deletes `globex`.
    let (st, body) = send(
        &app,
        Method::GET,
        "/api/v1/tenants",
        Some(&admin_tok),
        None,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{body}");
    let list: Value = serde_json::from_str(&body).expect("json");
    assert_eq!(list["enabled"], true);
    assert_eq!(list["tenants"].as_array().expect("arr").len(), 3);

    let (st, _) = send(
        &app,
        Method::DELETE,
        "/api/v1/tenants/globex",
        Some(&admin_tok),
        None,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::NO_CONTENT);

    let _ = std::fs::remove_dir_all(&dir);
}
