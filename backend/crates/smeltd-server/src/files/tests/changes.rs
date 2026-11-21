//! Rename and delete.

use axum::body::Body;
use axum::http::{Method, StatusCode};
use serde_json::json;

use super::{create, get, send};
use crate::test_util::temp_dir;

/// Rename moves files and folders, never overwrites, and moves revisions.
#[tokio::test]
async fn renames() {
    let dir = temp_dir("files-rename");
    create(&dir, "a.yaml", "a").await;
    create(&dir, "b.yaml", "b").await;
    create(&dir, "f/x.yaml", "x").await;
    let mv = |from: &'static str, to: &'static str| {
        let dir = dir.clone();
        async move {
            let body = json!({ "to": to }).to_string();
            send(
                &dir,
                Method::PATCH,
                &format!("/api/v1/files/{from}"),
                &[("content-type", "application/json")],
                body,
            )
            .await
        }
    };
    let r = mv("a.yaml", "moved/a2.yaml").await;
    assert_eq!(r.status, StatusCode::OK, "{}", r.text());
    assert_eq!(r.json(), json!({ "from": "a.yaml", "to": "moved/a2.yaml" }));
    assert_eq!(
        std::fs::read_to_string(dir.join("moved/a2.yaml")).expect("r"),
        "a"
    );
    let h = get(&dir, "/api/v1/history/moved/a2.yaml").await.json();
    assert_eq!(h["revisions"].as_array().expect("revs").len(), 1);
    assert_eq!(mv("b.yaml", "moved/a2.yaml").await.code(), "already_exists");
    assert_eq!(mv("nope", "z").await.code(), "not_found");
    assert_eq!(mv("f", "f/inner").await.code(), "invalid_path");
    assert_eq!(mv("f", "../x").await.code(), "invalid_path");
    assert_eq!(mv("f", "g").await.status, StatusCode::OK);
    assert_eq!(get(&dir, "/api/v1/files/g/x.yaml").await.text(), "x");
    assert_eq!(
        get(&dir, "/api/v1/history/g/x.yaml").await.json()["revisions"]
            .as_array()
            .expect("r")
            .len(),
        1
    );
    // A new file at an old path keeps its history merged on a move back.
    create(&dir, "f/x.yaml", "x2").await;
    send(
        &dir,
        Method::DELETE,
        "/api/v1/files/g/x.yaml",
        &[("if-match", "*")],
        Body::empty(),
    )
    .await;
    assert_eq!(mv("f/x.yaml", "g/x.yaml").await.status, StatusCode::OK);
    assert_eq!(
        get(&dir, "/api/v1/history/g/x.yaml").await.json()["revisions"]
            .as_array()
            .expect("r")
            .len(),
        2
    );
    let r = send(
        &dir,
        Method::PATCH,
        "/api/v1/files/b.yaml",
        &[("content-type", "application/json")],
        "{\"too\":1}",
    )
    .await;
    assert_eq!(r.status, StatusCode::UNPROCESSABLE_ENTITY);
}

/// Delete needs If-Match for files and recursive=true for full folders.
#[tokio::test]
async fn deletes() {
    let dir = temp_dir("files-delete");
    let tag = create(&dir, "a.yaml", "a").await;
    create(&dir, "f/x.yaml", "x").await;
    std::fs::create_dir(dir.join("empty")).expect("dir");
    let del = |uri: &'static str, hdr: Vec<(&'static str, String)>| {
        let dir = dir.clone();
        async move {
            let h: Vec<(&str, &str)> = hdr.iter().map(|(k, v)| (*k, v.as_str())).collect();
            send(&dir, Method::DELETE, uri, &h, Body::empty()).await
        }
    };
    assert_eq!(
        del("/api/v1/files/a.yaml", vec![]).await.status,
        StatusCode::PRECONDITION_REQUIRED
    );
    assert_eq!(
        del("/api/v1/files/a.yaml", vec![("if-match", "\"x\"".into())])
            .await
            .status,
        StatusCode::PRECONDITION_FAILED
    );
    assert_eq!(
        del("/api/v1/files/a.yaml", vec![("if-match", tag)])
            .await
            .status,
        StatusCode::NO_CONTENT
    );
    assert!(!dir.join("a.yaml").exists());
    assert_eq!(
        del("/api/v1/files/a.yaml", vec![]).await.code(),
        "not_found"
    );
    assert_eq!(del("/api/v1/files/f", vec![]).await.code(), "not_empty");
    assert_eq!(
        del("/api/v1/files/empty", vec![]).await.status,
        StatusCode::NO_CONTENT
    );
    std::fs::write(dir.join("f/edited.yaml"), "outside").expect("w");
    assert_eq!(
        del("/api/v1/files/f?recursive=true", vec![]).await.status,
        StatusCode::NO_CONTENT
    );
    assert!(!dir.join("f").exists());
    // Content edited outside the API was kept as a revision before deleting.
    let h = get(&dir, "/api/v1/history/f/edited.yaml").await.json();
    let id = h["revisions"][0]["id"].as_str().expect("id").to_owned();
    assert_eq!(
        get(
            &dir,
            &format!("/api/v1/history/f/edited.yaml?revision={id}")
        )
        .await
        .text(),
        "outside"
    );
}
