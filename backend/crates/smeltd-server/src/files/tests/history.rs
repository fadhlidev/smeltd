//! Revision list, diff, restore and the history cap.

use axum::body::Body;
use axum::http::{Method, StatusCode};
use serde_json::json;

use super::{create, get, send};
use crate::test_util::temp_dir;

/// History lists revisions newest first; diff and restore use them.
#[tokio::test]
async fn history_diff_restore() {
    let dir = temp_dir("files-history");
    let v1 = create(&dir, "p.yaml", "a\nb\n").await;
    let same = send(
        &dir,
        Method::PUT,
        "/api/v1/files/p.yaml",
        &[("if-match", &v1)],
        "a\nb\n",
    )
    .await;
    assert_eq!(same.status, StatusCode::OK);
    let r = send(
        &dir,
        Method::PUT,
        "/api/v1/files/p.yaml",
        &[("if-match", &v1)],
        "a\nc\n",
    )
    .await;
    let v2 = r.etag.expect("etag");
    let h = get(&dir, "/api/v1/history/p.yaml").await.json();
    let revs = h["revisions"].as_array().expect("revs").clone();
    assert_eq!(revs.len(), 2, "unchanged saves add nothing: {h}");
    assert_eq!(revs[0]["etag"], json!(v2));
    assert_eq!(revs[1]["etag"], json!(v1));
    assert!(revs[0]["created_at"].as_str().expect("t").ends_with('Z'));
    let (old, new) = (
        revs[1]["id"].as_str().expect("id"),
        revs[0]["id"].as_str().expect("id"),
    );
    assert!(old < new, "ids sort by time");
    let d = get(&dir, &format!("/api/v1/diff/p.yaml?from={old}"))
        .await
        .json();
    assert_eq!(
        d["diff"],
        "--- a/p.yaml\n+++ b/p.yaml\n@@ -1,2 +1,2 @@\n a\n-b\n+c\n"
    );
    let d = get(&dir, &format!("/api/v1/diff/p.yaml?from={new}&to={old}"))
        .await
        .json();
    assert!(d["diff"].as_str().expect("d").contains("-c\n+b\n"), "{d}");
    let restore = format!("/api/v1/restore/p.yaml?revision={old}");
    let r = send(&dir, Method::POST, &restore, &[], Body::empty()).await;
    assert_eq!(r.status, StatusCode::PRECONDITION_REQUIRED);
    let r = send(
        &dir,
        Method::POST,
        &restore,
        &[("if-match", &v2)],
        Body::empty(),
    )
    .await;
    assert_eq!(r.status, StatusCode::OK, "{}", r.text());
    assert_eq!(r.etag.as_deref(), Some(v1.as_str()));
    assert_eq!(
        std::fs::read_to_string(dir.join("p.yaml")).expect("r"),
        "a\nb\n"
    );
    assert_eq!(
        get(&dir, "/api/v1/history/p.yaml").await.json()["revisions"]
            .as_array()
            .expect("r")
            .len(),
        3
    );
    // A deleted file can be diffed against empty and restored.
    send(
        &dir,
        Method::DELETE,
        "/api/v1/files/p.yaml",
        &[("if-match", "*")],
        Body::empty(),
    )
    .await;
    let d = get(&dir, &format!("/api/v1/diff/p.yaml?from={old}"))
        .await
        .json();
    assert!(d["diff"].as_str().expect("d").contains("-a\n-b\n"), "{d}");
    let r = send(&dir, Method::POST, &restore, &[], Body::empty()).await;
    assert_eq!(r.status, StatusCode::CREATED);
    for uri in [
        "/api/v1/history/p.yaml?revision=nope".to_owned(),
        "/api/v1/history/p.yaml?revision=0190a1a2-0000-7000-8000-000000000000".to_owned(),
        "/api/v1/diff/p.yaml?from=../../smeltd.yaml".to_owned(),
    ] {
        assert_eq!(get(&dir, &uri).await.code(), "not_found", "{uri}");
    }
    let r = send(
        &dir,
        Method::POST,
        "/api/v1/restore/p.yaml",
        &[],
        Body::empty(),
    )
    .await;
    assert_eq!(r.code(), "invalid_path");
    assert_eq!(
        get(&dir, "/api/v1/history/never.yaml").await.json()["revisions"],
        json!([])
    );
    assert_eq!(
        get(&dir, "/api/v1/files").await.json()["files"]
            .as_array()
            .expect("f")
            .len(),
        1,
        "history hidden"
    );
}

/// Only the newest revisions are kept.
#[tokio::test]
async fn caps_history() {
    let dir = temp_dir("files-cap");
    let store = crate::files::store::Store::open(&dir).expect("store");
    let path = crate::files::path::RelPath::parse("p.yaml").expect("path");
    for i in 0..crate::files::history::KEEP + 3 {
        crate::files::history::keep(&store, &path, i.to_string().as_bytes()).expect("keep");
    }
    let revs = crate::files::history::list(&store, &path).expect("list");
    assert_eq!(revs.len(), crate::files::history::KEEP);
    let newest = crate::files::history::read(&store, &path, &revs[0].id).expect("read");
    assert_eq!(
        newest,
        (crate::files::history::KEEP + 2).to_string().as_bytes()
    );
}
