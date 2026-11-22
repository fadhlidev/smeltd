//! The secret store through the API: write-only, values never answered.

use axum::http::{Method, StatusCode};
use serde_json::json;

use crate::test_server::Server;

/// Values can be set, replaced and removed; only names come back, and a
/// stored value reaches a run.
#[tokio::test]
async fn sets_and_removes() {
    let s = Server::with_secret("secrets-api", "OLD", "v0");
    let (status, b) = s.get("/api/v1/secrets").await;
    assert_eq!(status, StatusCode::OK, "{b}");
    assert_eq!(b, json!({ "secrets": ["OLD"] }));
    let body = json!({ "value": "dir-q7x" });
    let (status, b) = s
        .send(Method::PUT, "/api/v1/secrets/DIR", Some(&body), None)
        .await;
    assert_eq!(status, StatusCode::CREATED, "{b}");
    assert_eq!(b, json!({ "name": "DIR" }));
    let (status, _) = s
        .send(
            Method::PUT,
            "/api/v1/secrets/DIR",
            Some(&json!({ "value": "." })),
            None,
        )
        .await;
    assert_eq!(status, StatusCode::OK);
    let (_, b) = s.get("/api/v1/secrets").await;
    assert_eq!(b, json!({ "secrets": ["DIR", "OLD"] }));
    assert!(!b.to_string().contains("dir-q7x"));
    s.write(
        "connections/a.yaml",
        "type: sqlite\ndatabase: \"${secret:DIR}/a.db\"\n",
    );
    s.sqlite("a.db", "CREATE TABLE t (x INTEGER);").await;
    let (_, b) = s
        .post("/api/v1/connections/test", &json!({ "name": "a" }))
        .await;
    assert_eq!(b["ok"], true, "{b}");
    let (status, _) = s
        .send(Method::DELETE, "/api/v1/secrets/DIR", None, None)
        .await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    let (status, b) = s
        .send(Method::DELETE, "/api/v1/secrets/DIR", None, None)
        .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{b}");
    let (_, b) = s.get("/api/v1/secrets").await;
    assert_eq!(b, json!({ "secrets": ["OLD"] }));
}

/// No route reads a value back; bad names and bodies are refused.
#[tokio::test]
async fn never_reads_values() {
    let s = Server::with_secret("secrets-wo", "PW", "pw-hidden");
    let (status, b) = s.get("/api/v1/secrets/PW").await;
    assert_eq!(status, StatusCode::METHOD_NOT_ALLOWED, "{b}");
    assert!(!b.to_string().contains("pw-hidden"));
    for name in ["1x", "a-b"] {
        let uri = format!("/api/v1/secrets/{name}");
        let (status, b) = s
            .send(Method::PUT, &uri, Some(&json!({ "value": "v" })), None)
            .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{b}");
        assert_eq!(b["error"]["code"], "invalid_name");
    }
    let (status, _) = s
        .send(
            Method::PUT,
            "/api/v1/secrets/X",
            Some(&json!({ "v": 1 })),
            None,
        )
        .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
}

/// A store that can't be read is a 500 naming the file only.
#[tokio::test]
async fn reports_broken_stores() {
    let s = Server::with_secret("secrets-broken", "PW", "pw-x");
    std::fs::write(&s.store.file, "not json").expect("break");
    let (status, b) = s.get("/api/v1/secrets").await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{b}");
    assert_eq!(b["error"]["code"], "secret_store");
    let (status, _) = s
        .send(
            Method::PUT,
            "/api/v1/secrets/A",
            Some(&json!({ "value": "v" })),
            None,
        )
        .await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    let (status, _) = s
        .send(Method::DELETE, "/api/v1/secrets/A", None, None)
        .await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
}
