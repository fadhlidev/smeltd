//! Environment files through the API.

use axum::http::{Method, StatusCode};
use serde_json::json;

use crate::test_server::Server;

/// Environments list by name; reading gives variables, ETag and
/// problems with lines.
#[tokio::test]
async fn lists_and_reads() {
    let s = Server::new("env-read");
    let (status, b) = s.get("/api/v1/environments").await;
    assert_eq!(status, StatusCode::OK, "{b}");
    assert_eq!(b, json!({ "environments": [] }));
    s.write("env/prod.yaml", "ROWS: 10\nNAME: x\n");
    s.write("env/dev.yaml", "bad-name: 1\n");
    let (_, b) = s.get("/api/v1/environments").await;
    assert_eq!(b, json!({ "environments": ["dev", "prod"] }));
    let (_, b) = s.get("/api/v1/environments/prod").await;
    assert_eq!(b["vars"], json!({ "ROWS": 10, "NAME": "x" }));
    assert_eq!(b["problems"], json!([]));
    assert!(b["etag"].is_string(), "{b}");
    let (_, b) = s.get("/api/v1/environments/dev").await;
    assert!(b["vars"].is_null(), "{b}");
    assert_eq!(b["problems"][0]["location"]["line"], 1, "{b}");
    let (status, _) = s.get("/api/v1/environments/none").await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, b) = s.get("/api/v1/environments/-x").await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{b}");
}

/// Saving writes YAML that runs read; replacing and deleting need the
/// current ETag; bad names are refused.
#[tokio::test]
async fn saves_and_deletes() {
    let s = Server::new("env-save");
    let uri = "/api/v1/environments/dev";
    let vars = json!({ "vars": { "ROWS": 5, "SCHEMA": "a: b", "ON": true } });
    let (status, made) = s.send(Method::PUT, uri, Some(&vars), None).await;
    assert_eq!(status, StatusCode::CREATED, "{made}");
    let (_, read) = s.get(uri).await;
    assert_eq!(read["vars"], vars["vars"]);
    assert_eq!(read["etag"], made["etag"]);
    let empty = json!({ "vars": {} });
    let (status, _) = s.send(Method::PUT, uri, Some(&empty), None).await;
    assert_eq!(status, StatusCode::PRECONDITION_REQUIRED);
    let tag = made["etag"].as_str().expect("etag");
    let (status, b) = s.send(Method::PUT, uri, Some(&empty), Some(tag)).await;
    assert_eq!(status, StatusCode::OK, "{b}");
    let (_, read) = s.get(uri).await;
    assert_eq!(read["vars"], json!({}));
    let bad = json!({ "vars": { "OK": 1, "no-dash": 2, "1st": 3 } });
    let (status, b) = s
        .send(Method::PUT, "/api/v1/environments/x", Some(&bad), None)
        .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{b}");
    assert_eq!(b["error"]["code"], "invalid_environment");
    assert_eq!(
        b["error"]["issues"].as_array().map(Vec::len),
        Some(2),
        "{b}"
    );
    assert!(!s.dir.join("env/x.yaml").exists());
    let tag = read["etag"].as_str().expect("etag");
    let (status, _) = s.send(Method::DELETE, uri, None, None).await;
    assert_eq!(status, StatusCode::PRECONDITION_REQUIRED);
    let (status, _) = s.send(Method::DELETE, uri, None, Some(tag)).await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    assert!(!s.dir.join("env/dev.yaml").exists());
}

/// A saved environment feeds a run's `${...}` values.
#[tokio::test]
async fn feeds_runs() {
    let s = Server::new("env-run");
    let vars = json!({ "vars": { "DB": "a.db" } });
    let (status, _) = s
        .send(Method::PUT, "/api/v1/environments/dev", Some(&vars), None)
        .await;
    assert_eq!(status, StatusCode::CREATED);
    s.write("connections/a.yaml", "type: sqlite\ndatabase: ${DB}\n");
    s.sqlite("a.db", "CREATE TABLE t (x INTEGER);").await;
    let (status, b) = s
        .post(
            "/api/v1/connections/test",
            &json!({ "name": "a", "env": "dev" }),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{b}");
    assert_eq!(b["ok"], true, "{b}");
}
