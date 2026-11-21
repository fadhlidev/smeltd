//! HTTP tests of the git routes against real repositories made with the
//! `git` binary (global and system git config are ignored, so the
//! developer's settings can't leak in).

mod writes;

use std::path::{Path, PathBuf};
use std::process::Command;

use axum::http::{Method, StatusCode};
use serde_json::{Value, json};

use crate::files::tests::{Res, get, send};
use crate::test_util::temp_dir;

/// Runs `git args...` in `dir` with a fixed identity; panics on failure.
pub(super) fn sh(dir: &Path, args: &[&str]) -> String {
    let out = Command::new("git")
        .args(args)
        .current_dir(dir)
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .output()
        .expect("git runs");
    assert!(
        out.status.success(),
        "git {args:?}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).trim().to_owned()
}

/// A fresh repository on `main` with a local identity, no commits yet.
pub(super) fn repo(name: &str) -> PathBuf {
    let dir = temp_dir(&format!("git-{name}"));
    sh(&dir, &["init", "-q", "-b", "main"]);
    for (k, v) in [
        ("user.name", "Ana"),
        ("user.email", "ana@example.com"),
        ("commit.gpgsign", "false"),
    ] {
        sh(&dir, &["config", k, v]);
    }
    dir
}

/// Writes `body` to `dir/path`, creating folders.
pub(super) fn write(dir: &Path, path: &str, body: &str) {
    let p = dir.join(path);
    std::fs::create_dir_all(p.parent().expect("parent")).expect("mkdir");
    std::fs::write(p, body).expect("write");
}

/// A repository with one commit holding `a.pipeline.yaml`.
pub(super) fn committed(name: &str) -> PathBuf {
    let dir = repo(name);
    write(&dir, "a.pipeline.yaml", "one\n");
    sh(&dir, &["add", "."]);
    sh(&dir, &["commit", "-q", "-m", "first"]);
    dir
}

/// POST with a JSON body.
pub(super) async fn post(dir: &Path, uri: &str, body: Value) -> Res {
    send(
        dir,
        Method::POST,
        uri,
        &[("content-type", "application/json")],
        body.to_string(),
    )
    .await
}

/// A project outside any repository answers 404 on every git route.
#[tokio::test]
async fn needs_a_repository() {
    let dir = temp_dir("git-none");
    for uri in [
        "/api/v1/git/status",
        "/api/v1/git/branches",
        "/api/v1/git/log",
    ] {
        let r = get(&dir, uri).await;
        assert_eq!(r.status, StatusCode::NOT_FOUND, "{uri}");
        assert_eq!(r.code(), "not_a_repository");
    }
}

/// Before the first commit: a branch, no head, untracked files listed and
/// dot folders hidden.
#[tokio::test]
async fn status_of_a_new_repository() {
    let dir = repo("new");
    write(&dir, "a.pipeline.yaml", "x\n");
    write(&dir, ".smeltd/history/a", "x\n");
    let r = get(&dir, "/api/v1/git/status").await;
    assert_eq!(r.status, StatusCode::OK, "{}", r.text());
    let j = r.json();
    assert_eq!(j["branch"], "main");
    assert_eq!(j["head"], Value::Null);
    assert_eq!(
        (j["ahead"].as_u64(), j["behind"].as_u64()),
        (Some(0), Some(0))
    );
    assert_eq!(
        j["changes"],
        json!([{ "path": "a.pipeline.yaml", "unstaged": "added" }])
    );
    let r = get(&dir, "/api/v1/git/log").await;
    assert_eq!(r.json(), json!({ "commits": [] }));
}

/// Staged and unstaged changes of each kind, one entry per path.
#[tokio::test]
async fn status_lists_changes() {
    let dir = committed("changes");
    write(&dir, "b.pipeline.yaml", "b\n");
    sh(&dir, &["add", "b.pipeline.yaml"]);
    write(&dir, "b.pipeline.yaml", "b2\n");
    write(&dir, "a.pipeline.yaml", "two\n");
    write(&dir, "c.txt", "c\n");
    let j = get(&dir, "/api/v1/git/status").await.json();
    assert_eq!(j["head"].as_str().map(str::len), Some(40));
    assert_eq!(
        j["changes"],
        json!([
            { "path": "a.pipeline.yaml", "unstaged": "modified" },
            { "path": "b.pipeline.yaml", "staged": "added", "unstaged": "modified" },
            { "path": "c.txt", "unstaged": "added" },
        ])
    );
    sh(&dir, &["rm", "-q", "--cached", "a.pipeline.yaml"]);
    let j = get(&dir, "/api/v1/git/status").await.json();
    assert_eq!(j["changes"][0]["staged"], "deleted");
}

/// A project in a subfolder sees only its own changes, with paths relative
/// to the project.
#[tokio::test]
async fn project_in_a_subfolder() {
    let root = repo("sub");
    write(&root, "outside.txt", "o\n");
    write(&root, "proj/smeltd.yaml", "name: p\n");
    write(&root, "proj/a.pipeline.yaml", "a\n");
    let dir = root.join("proj");
    let j = get(&dir, "/api/v1/git/status").await.json();
    let paths: Vec<&str> = j["changes"]
        .as_array()
        .expect("list")
        .iter()
        .map(|c| c["path"].as_str().expect("path"))
        .collect();
    assert_eq!(paths, ["a.pipeline.yaml", "smeltd.yaml"]);
    sh(&root, &["add", "."]);
    sh(&root, &["commit", "-q", "-m", "init"]);
    write(&root, "proj/a.pipeline.yaml", "b\n");
    let r = get(&dir, "/api/v1/git/diff/a.pipeline.yaml").await;
    assert!(
        r.json()["diff"].as_str().expect("diff").contains("-a\n+b"),
        "{}",
        r.text()
    );
}

/// Branches: sorted, current marked, upstream shown; a detached head has no
/// branch.
#[tokio::test]
async fn lists_branches() {
    let dir = committed("branches");
    sh(&dir, &["branch", "feature"]);
    let j = get(&dir, "/api/v1/git/branches").await.json();
    let list = j["branches"].as_array().expect("list");
    let names: Vec<&str> = list
        .iter()
        .map(|b| b["name"].as_str().expect("n"))
        .collect();
    assert_eq!(names, ["feature", "main"]);
    assert_eq!(list[1]["current"], true);
    assert_eq!(list[0]["current"], false);
    assert_eq!(list[0]["head"], list[1]["head"]);
    sh(&dir, &["checkout", "-q", "--detach"]);
    let j = get(&dir, "/api/v1/git/status").await.json();
    assert_eq!(j["branch"], Value::Null);
    assert!(j["head"].is_string());
}

/// Log: newest first, summary only, author and RFC 3339 time; `limit`
/// is clamped.
#[tokio::test]
async fn shows_the_log() {
    let dir = committed("log");
    write(&dir, "a.pipeline.yaml", "two\n");
    sh(&dir, &["commit", "-q", "-am", "second\n\nbody text"]);
    let j = get(&dir, "/api/v1/git/log").await.json();
    let commits = j["commits"].as_array().expect("list");
    assert_eq!(commits.len(), 2);
    assert_eq!(commits[0]["summary"], "second");
    assert_eq!(commits[0]["author"], "Ana");
    assert_eq!(commits[0]["email"], "ana@example.com");
    assert!(commits[0]["time"].as_str().expect("t").ends_with('Z'));
    assert_eq!(commits[1]["id"], sh(&dir, &["rev-parse", "HEAD~1"]));
    let j = get(&dir, "/api/v1/git/log?limit=0").await.json();
    assert_eq!(j["commits"].as_array().map(Vec::len), Some(1));
}

/// Diff: modified, new and deleted files; unknown and bad paths.
#[tokio::test]
async fn diffs_against_head() {
    let dir = committed("diff");
    let diff = |r: Res| r.json()["diff"].as_str().unwrap_or("").to_owned();
    assert_eq!(
        diff(get(&dir, "/api/v1/git/diff/a.pipeline.yaml").await),
        ""
    );
    write(&dir, "a.pipeline.yaml", "two\n");
    let d = diff(get(&dir, "/api/v1/git/diff/a.pipeline.yaml").await);
    assert!(d.contains("-one\n+two\n"), "{d}");
    write(&dir, "n.pipeline.yaml", "new\n");
    let d = diff(get(&dir, "/api/v1/git/diff/n.pipeline.yaml").await);
    assert!(d.contains("+new\n"), "{d}");
    std::fs::remove_file(dir.join("a.pipeline.yaml")).expect("rm");
    let d = diff(get(&dir, "/api/v1/git/diff/a.pipeline.yaml").await);
    assert!(d.contains("-one\n"), "{d}");
    let r = get(&dir, "/api/v1/git/diff/missing.yaml").await;
    assert_eq!(
        (r.status, r.code().as_str()),
        (StatusCode::NOT_FOUND, "not_found")
    );
    let r = get(&dir, "/api/v1/git/diff/.git/config").await;
    assert_eq!(r.status, StatusCode::BAD_REQUEST);
}
