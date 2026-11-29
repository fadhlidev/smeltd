//! Storage names through the API.

use axum::http::StatusCode;
use serde_json::json;

use crate::test_server::Server;

/// Storages list by name, sorted; other files in the folder are skipped.
#[tokio::test]
async fn lists_names() {
    let s = Server::new("storages-list");
    let (status, b) = s.get("/api/v1/storages").await;
    assert_eq!(status, StatusCode::OK, "{b}");
    assert_eq!(b, json!({ "storages": [] }));
    s.write("storages/lake.yaml", "type: s3\n");
    s.write("storages/archive.yaml", "type: gcs\n");
    s.write("storages/notes.txt", "x\n");
    let (_, b) = s.get("/api/v1/storages").await;
    assert_eq!(b, json!({ "storages": ["archive", "lake"] }));
}
