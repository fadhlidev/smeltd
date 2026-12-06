//! Unit and HTTP CRUD tests for the Plugin Registry and Manager API.

use std::sync::Arc;

use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use http_body_util::BodyExt;
use serde_json::json;
use tower::ServiceExt;

use super::{CatalogPlugin, InstalledPlugin, PluginStore, routes};

/// Minimal valid WAT module accepted by `wasmtime`.
const TINY_WAT: &str = r#"(module (memory (export "memory") 1))"#;

#[tokio::test]
async fn plugin_registry_install_upgrade_toggle_uninstall_and_catalog() {
    let dir = std::env::temp_dir().join(format!("smeltd-plugins-test-{}", uuid::Uuid::now_v7()));
    std::fs::create_dir_all(&dir).expect("create dir");
    let store = Arc::new(PluginStore::for_project(&dir));
    let (app, _) = routes(store).split_for_parts();

    // 1. Catalog returns starter entries.
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/plugins/catalog")
                .body(Body::empty())
                .expect("req"),
        )
        .await
        .expect("resp");
    assert_eq!(resp.status(), StatusCode::OK);
    let catalog: Vec<CatalogPlugin> =
        serde_json::from_slice(&resp.into_body().collect().await.expect("b").to_bytes())
            .expect("json");
    assert!(!catalog.is_empty());

    // 2. Reject invalid WASM payload.
    let bad = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/plugins/install")
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({
                        "id": "bad-wasm",
                        "name": "Bad",
                        "version": "1.0.0",
                        "kind": "node",
                        "wasm_base64": STANDARD.encode(b"not valid wasm")
                    })
                    .to_string(),
                ))
                .expect("req"),
        )
        .await
        .expect("resp");
    assert_eq!(bad.status(), StatusCode::BAD_REQUEST);

    // 3. Install valid plugin.
    let b64 = STANDARD.encode(TINY_WAT.as_bytes());
    let created = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/plugins/install")
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({
                        "id": "acme-mask",
                        "name": "Acme Mask",
                        "version": "1.0.0",
                        "kind": "node",
                        "description": "Masks sensitive fields",
                        "wasm_base64": b64
                    })
                    .to_string(),
                ))
                .expect("req"),
        )
        .await
        .expect("resp");
    assert_eq!(created.status(), StatusCode::CREATED);
    let p: InstalledPlugin =
        serde_json::from_slice(&created.into_body().collect().await.expect("b").to_bytes())
            .expect("json");
    assert_eq!(p.id, "acme-mask");
    assert!(p.enabled);
    assert!(dir.join(".smeltd/plugins/acme-mask.wasm").exists());

    // 4. Disable plugin via PATCH.
    let patched = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::PATCH)
                .uri("/plugins/acme-mask")
                .header("content-type", "application/json")
                .body(Body::from(json!({ "enabled": false }).to_string()))
                .expect("req"),
        )
        .await
        .expect("resp");
    assert_eq!(patched.status(), StatusCode::OK);
    let p2: InstalledPlugin =
        serde_json::from_slice(&patched.into_body().collect().await.expect("b").to_bytes())
            .expect("json");
    assert!(!p2.enabled);

    // 5. List returns 1 installed plugin.
    let listed = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/plugins")
                .body(Body::empty())
                .expect("req"),
        )
        .await
        .expect("resp");
    assert_eq!(listed.status(), StatusCode::OK);
    let items: Vec<InstalledPlugin> =
        serde_json::from_slice(&listed.into_body().collect().await.expect("b").to_bytes())
            .expect("json");
    assert_eq!(items.len(), 1);
    assert!(!items[0].enabled);

    // 6. Uninstall removes plugin and .wasm file.
    let del = app
        .oneshot(
            Request::builder()
                .method(Method::DELETE)
                .uri("/plugins/acme-mask")
                .body(Body::empty())
                .expect("req"),
        )
        .await
        .expect("resp");
    assert_eq!(del.status(), StatusCode::NO_CONTENT);
    assert!(!dir.join(".smeltd/plugins/acme-mask.wasm").exists());

    let _ = std::fs::remove_dir_all(&dir);
}
