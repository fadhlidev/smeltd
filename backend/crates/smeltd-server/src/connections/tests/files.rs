//! Connection files through the API: listing, reading, saving with the
//! file rules (ETag, `If-Match`) and deleting.

use axum::http::{Method, StatusCode};
use serde_json::json;

use super::{Server, summaries};

/// Saved connections list by name with their type and whether they are
/// usable; other files are left out.
#[tokio::test]
async fn lists_connections() {
    let s = Server::new("conn-list");
    let (status, body) = s.get("/api/v1/connections").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body, json!({ "connections": [] }));
    s.write("connections/b.yaml", "type: sqlite\ndatabase: b.db\n");
    s.write("connections/a.yaml", "type: oracle\n");
    s.write("connections/broken.yaml", "type: [\n");
    s.write("connections/notes.txt", "x");
    s.write("connections/sub/c.yaml", "type: sqlite\n");
    let (_, body) = s.get("/api/v1/connections").await;
    assert_eq!(
        body["connections"],
        json!([
            { "name": "a", "type": "oracle", "ok": false },
            { "name": "b", "type": "sqlite", "ok": true },
            { "name": "broken", "type": null, "ok": false },
        ])
    );
}

/// Reading gives the keys, ETag and problems; unreadable files keep
/// their problems with lines.
#[tokio::test]
async fn reads_a_connection() {
    let s = Server::new("conn-read");
    s.write(
        "connections/shop.yaml",
        "type: sqlite\ndatabase: shop.db\nbogus: 1\n",
    );
    let (status, body) = s.get("/api/v1/connections/shop").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        body["keys"],
        json!({ "type": "sqlite", "database": "shop.db", "bogus": 1 })
    );
    assert!(
        body["etag"].as_str().is_some_and(|t| t.starts_with('"')),
        "{body}"
    );
    assert!(
        body["problems"][0]["summary"]
            .as_str()
            .unwrap_or_default()
            .contains("\"bogus\"")
    );
    s.write("connections/bad.yaml", "type: sqlite\n  x: [\n");
    let (_, body) = s.get("/api/v1/connections/bad").await;
    assert!(body["keys"].is_null(), "{body}");
    assert!(body["problems"][0]["location"]["line"].is_u64(), "{body}");
    let (status, body) = s.get("/api/v1/connections/missing").await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    let (status, body) = s.get("/api/v1/connections/-x").await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(body["error"]["code"], "invalid_name");
}

/// Saving writes YAML that reads back; replacing needs the current ETag.
#[tokio::test]
async fn saves_connections() {
    let s = Server::new("conn-save");
    let keys = json!({ "keys": {
        "database": "shop", "type": "postgres", "host": "${DB_HOST}",
        "user": "etl", "password": "${secret:SHOP}"
    }});
    let uri = "/api/v1/connections/shop";
    let (status, made) = s.send(Method::PUT, uri, Some(&keys), None).await;
    assert_eq!(status, StatusCode::CREATED, "{made}");
    let text = s.read("connections/shop.yaml");
    assert!(text.starts_with("type: postgres\nhost: "), "{text}");
    let (_, read) = s.get(uri).await;
    assert_eq!(read["keys"], keys["keys"]);
    assert_eq!(read["etag"], made["etag"]);
    assert_eq!(read["problems"], json!([]));
    let again = json!({ "keys": { "type": "sqlite", "database": "a.db" } });
    let (status, body) = s.send(Method::PUT, uri, Some(&again), None).await;
    assert_eq!(status, StatusCode::PRECONDITION_REQUIRED, "{body}");
    let (status, body) = s
        .send(Method::PUT, uri, Some(&again), Some("\"stale\""))
        .await;
    assert_eq!(status, StatusCode::PRECONDITION_FAILED, "{body}");
    let tag = made["etag"].as_str().expect("etag");
    let (status, body) = s.send(Method::PUT, uri, Some(&again), Some(tag)).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        s.read("connections/shop.yaml"),
        "type: sqlite\ndatabase: a.db\n"
    );
}

/// Bad keys and plain passwords are refused with every problem and
/// nothing is written.
#[tokio::test]
async fn refuses_bad_connections() {
    let s = Server::new("conn-refuse");
    let body = json!({ "keys": { "type": "postgress", "password": "hunter2" } });
    let (status, b) = s
        .send(Method::PUT, "/api/v1/connections/x", Some(&body), None)
        .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{b}");
    assert_eq!(b["error"]["code"], "invalid_connection");
    let all = summaries(&b);
    assert_eq!(all.len(), 2, "{b}");
    assert!(all[1].contains("secret reference"), "{b}");
    assert!(!b.to_string().contains("hunter2"), "{b}");
    assert!(!s.dir.join("connections/x.yaml").exists());
    let (status, b) = s
        .send(
            Method::PUT,
            "/api/v1/connections/x",
            Some(&json!({ "type": "sqlite" })),
            None,
        )
        .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{b}");
}

/// Deleting needs the current ETag.
#[tokio::test]
async fn deletes_connections() {
    let s = Server::new("conn-delete");
    s.write("connections/a.yaml", "type: sqlite\ndatabase: a.db\n");
    let uri = "/api/v1/connections/a";
    let (status, _) = s.send(Method::DELETE, uri, None, None).await;
    assert_eq!(status, StatusCode::PRECONDITION_REQUIRED);
    let (_, read) = s.get(uri).await;
    let tag = read["etag"].as_str().expect("etag");
    let (status, _) = s.send(Method::DELETE, uri, None, Some(tag)).await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    assert!(!s.dir.join("connections/a.yaml").exists());
    let (status, _) = s.send(Method::DELETE, uri, None, Some(tag)).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}
