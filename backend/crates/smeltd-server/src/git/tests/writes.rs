//! Git write routes: commit, branches, switch, pull, push, and 501 without
//! a git binary.

use axum::body::Body;
use axum::http::{Request, StatusCode};
use serde_json::json;
use tower::ServiceExt;

use super::{committed, post, repo, sh, write};
use crate::files::tests::get;
use crate::test_util::{app_git, empty_store, temp_dir};

/// Commit with no paths takes every project change, but never dot folders;
/// a second commit with nothing left is a 409.
#[tokio::test]
async fn commits_all_changes() {
    let dir = repo("commit-all");
    write(&dir, "a.pipeline.yaml", "a\n");
    write(&dir, "d/b.workflow.yaml", "b\n");
    write(&dir, ".smeltd/history/x", "x\n");
    let r = post(&dir, "/api/v1/git/commit", json!({ "message": "add" })).await;
    assert_eq!(r.status, StatusCode::CREATED, "{}", r.text());
    let j = r.json();
    assert_eq!(j["commit"], sh(&dir, &["rev-parse", "HEAD"]));
    assert_eq!(j["paths"], json!(["a.pipeline.yaml", "d/b.workflow.yaml"]));
    assert_eq!(
        sh(&dir, &["ls-files"]),
        "a.pipeline.yaml\nd/b.workflow.yaml"
    );
    let r = post(&dir, "/api/v1/git/commit", json!({ "message": "again" })).await;
    assert_eq!(
        (r.status, r.code().as_str()),
        (StatusCode::CONFLICT, "nothing_to_commit")
    );
}

/// Commit with paths takes only those (deletions too), with the given
/// author; other staged work stays uncommitted.
#[tokio::test]
async fn commits_chosen_paths() {
    let dir = committed("commit-some");
    write(&dir, "b.pipeline.yaml", "b\n");
    write(&dir, "c.pipeline.yaml", "c\n");
    sh(&dir, &["add", "c.pipeline.yaml"]);
    std::fs::remove_file(dir.join("a.pipeline.yaml")).expect("rm");
    let body = json!({
        "message": "pick",
        "paths": ["a.pipeline.yaml", "b.pipeline.yaml"],
        "author": { "name": "Bo", "email": "bo@example.com" },
    });
    let r = post(&dir, "/api/v1/git/commit", body).await;
    assert_eq!(r.status, StatusCode::CREATED, "{}", r.text());
    assert_eq!(
        sh(&dir, &["log", "-1", "--format=%an <%ae> %cn %s"]),
        "Bo <bo@example.com> Bo pick"
    );
    let shown = sh(&dir, &["show", "--name-status", "--format=", "HEAD"]);
    assert_eq!(shown, "D\ta.pipeline.yaml\nA\tb.pipeline.yaml");
    let j = get(&dir, "/api/v1/git/status").await.json();
    assert_eq!(
        j["changes"],
        json!([{ "path": "c.pipeline.yaml", "staged": "added" }])
    );
}

/// Bad commit requests are 400s and never reach git; git's own refusal is a
/// 409 with its message.
#[tokio::test]
async fn rejects_bad_commits() {
    let dir = committed("commit-bad");
    for (body, code) in [
        (json!({ "message": "  " }), "invalid_request"),
        (json!({ "message": "m", "paths": ["../x"] }), "invalid_path"),
        (
            json!({ "message": "m", "paths": [".git/config"] }),
            "invalid_path",
        ),
        (
            json!({ "message": "m", "author": { "name": "", "email": "e" } }),
            "invalid_request",
        ),
    ] {
        let r = post(&dir, "/api/v1/git/commit", body.clone()).await;
        assert_eq!(r.status, StatusCode::BAD_REQUEST, "{body}: {}", r.text());
        assert_eq!(r.code(), code, "{body}");
    }
    let r = post(
        &dir,
        "/api/v1/git/commit",
        json!({ "message": "m", "paths": ["nope.yaml"] }),
    )
    .await;
    assert_eq!(
        (r.status, r.code().as_str()),
        (StatusCode::CONFLICT, "git_failed")
    );
    assert!(
        r.json()["error"]["message"]
            .as_str()
            .expect("m")
            .starts_with("git add failed:")
    );
}

/// Create a branch, switch to it and back; bad names are 400; git refuses
/// a switch that would lose local changes.
#[tokio::test]
async fn creates_and_switches_branches() {
    let dir = committed("switch");
    let r = post(
        &dir,
        "/api/v1/git/branches",
        json!({ "name": "feat/x", "switch": true }),
    )
    .await;
    assert_eq!(r.status, StatusCode::CREATED, "{}", r.text());
    assert_eq!(r.json()["branches"][0]["name"], "feat/x");
    assert_eq!(r.json()["branches"][0]["current"], true);
    write(&dir, "a.pipeline.yaml", "feat\n");
    sh(&dir, &["commit", "-q", "-am", "feat"]);
    let r = post(&dir, "/api/v1/git/switch", json!({ "branch": "main" })).await;
    assert_eq!(r.status, StatusCode::OK, "{}", r.text());
    assert_eq!(r.json()["branch"], "main");
    assert_eq!(
        std::fs::read_to_string(dir.join("a.pipeline.yaml")).expect("r"),
        "one\n"
    );
    let r = post(
        &dir,
        "/api/v1/git/branches",
        json!({ "name": "old", "from": "feat/x" }),
    )
    .await;
    assert_eq!(r.status, StatusCode::CREATED);
    assert_eq!(
        sh(&dir, &["rev-parse", "old"]),
        sh(&dir, &["rev-parse", "feat/x"])
    );
    write(&dir, "a.pipeline.yaml", "dirty\n");
    let r = post(&dir, "/api/v1/git/switch", json!({ "branch": "feat/x" })).await;
    assert_eq!(
        (r.status, r.code().as_str()),
        (StatusCode::CONFLICT, "git_failed")
    );
    for name in ["-f", "a..b", "HEAD", "x y", ""] {
        let r = post(&dir, "/api/v1/git/switch", json!({ "branch": name })).await;
        assert_eq!(r.status, StatusCode::BAD_REQUEST, "{name}");
        let r = post(
            &dir,
            "/api/v1/git/branches",
            json!({ "name": "ok", "from": name }),
        )
        .await;
        assert_eq!(r.status, StatusCode::BAD_REQUEST, "from {name}");
    }
    let r = post(&dir, "/api/v1/git/switch", json!({ "branch": "nope" })).await;
    assert_eq!(r.status, StatusCode::CONFLICT);
}

/// Push to and pull from a local remote; ahead/behind follow.
#[tokio::test]
async fn pushes_and_pulls() {
    let base = temp_dir("git-remote");
    let remote = base.join("remote.git");
    sh(&base, &["init", "-q", "--bare", "-b", "main", "remote.git"]);
    let dir = committed("push");
    let url = remote.to_str().expect("utf-8");
    sh(&dir, &["remote", "add", "origin", url]);
    sh(&dir, &["push", "-q", "-u", "origin", "main"]);
    write(&dir, "a.pipeline.yaml", "two\n");
    sh(&dir, &["commit", "-q", "-am", "two"]);
    let j = get(&dir, "/api/v1/git/status").await.json();
    assert_eq!(
        (j["upstream"].as_str(), j["ahead"].as_u64()),
        (Some("origin/main"), Some(1))
    );
    let j = get(&dir, "/api/v1/git/branches").await.json();
    assert_eq!(j["branches"][0]["upstream"], "origin/main");
    let r = post(&dir, "/api/v1/git/push", json!({})).await;
    assert_eq!(r.status, StatusCode::OK, "{}", r.text());
    assert_eq!(r.json()["ahead"], 0);

    let other = base.join("other");
    sh(&base, &["clone", "-q", url, "other"]);
    for (k, v) in [("user.name", "Cy"), ("user.email", "cy@example.com")] {
        sh(&other, &["config", k, v]);
    }
    write(&other, "a.pipeline.yaml", "three\n");
    sh(&other, &["commit", "-q", "-am", "three"]);
    sh(&other, &["push", "-q"]);
    sh(&dir, &["fetch", "-q"]);
    assert_eq!(get(&dir, "/api/v1/git/status").await.json()["behind"], 1);
    let r = post(&dir, "/api/v1/git/pull", json!({})).await;
    assert_eq!(r.status, StatusCode::OK, "{}", r.text());
    assert_eq!(r.json()["behind"], 0);
    assert_eq!(
        std::fs::read_to_string(dir.join("a.pipeline.yaml")).expect("r"),
        "three\n"
    );
}

/// Without a git binary writes are 501 and reads keep working.
#[tokio::test]
async fn writes_need_git() {
    let dir = committed("nogit");
    let call = |method: &str, uri: &str, body: &str| {
        let app = app_git(empty_store(), &dir, "/nonexistent/git");
        let req = Request::builder()
            .method(method)
            .uri(uri)
            .header("content-type", "application/json")
            .body(Body::from(body.to_owned()))
            .expect("request");
        async move { app.oneshot(req).await.expect("infallible").status() }
    };
    for (uri, body) in [
        ("commit", r#"{"message":"m","paths":["a.pipeline.yaml"]}"#),
        ("pull", "{}"),
        ("push", "{}"),
        ("switch", r#"{"branch":"main"}"#),
        ("branches", r#"{"name":"b"}"#),
    ] {
        let status = call("POST", &format!("/api/v1/git/{uri}"), body).await;
        assert_eq!(status, StatusCode::NOT_IMPLEMENTED, "{uri}");
    }
    assert_eq!(call("GET", "/api/v1/git/status", "").await, StatusCode::OK);
}
