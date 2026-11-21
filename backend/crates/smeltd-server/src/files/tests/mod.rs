//! File API tests through the router: real folder, real HTTP semantics.
//! Helpers live here; [`changes`] covers rename/delete, [`history`] revisions.

mod changes;
mod history;

use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use http_body_util::BodyExt;
use serde_json::{Value, json};
use tower::ServiceExt;

use crate::test_util::{app_in, temp_dir};

/// One response: status, headers and raw body.
pub(super) struct Res {
    /// HTTP status.
    pub(super) status: StatusCode,
    /// `ETag` header, if any.
    pub(super) etag: Option<String>,
    /// Raw body.
    pub(super) body: Vec<u8>,
}

impl Res {
    /// Body parsed as JSON (`null` when it isn't).
    pub(super) fn json(&self) -> Value {
        serde_json::from_slice(&self.body).unwrap_or(Value::Null)
    }

    /// Body as text.
    pub(super) fn text(&self) -> String {
        String::from_utf8_lossy(&self.body).into_owned()
    }

    /// Error `code` of an error body.
    pub(super) fn code(&self) -> String {
        self.json()["error"]["code"]
            .as_str()
            .unwrap_or("")
            .to_owned()
    }
}

/// Sends a request to the project in `dir` with optional headers and body.
pub(super) async fn send(
    dir: &std::path::Path,
    method: Method,
    uri: &str,
    headers: &[(&str, &str)],
    body: impl Into<Body>,
) -> Res {
    let mut req = Request::builder().method(method).uri(uri);
    for (k, v) in headers {
        req = req.header(*k, *v);
    }
    let res = app_in(dir)
        .oneshot(req.body(body.into()).expect("request"))
        .await
        .expect("infallible");
    let status = res.status();
    let etag = res
        .headers()
        .get("etag")
        .map(|v| v.to_str().expect("ascii").to_owned());
    let body = res
        .into_body()
        .collect()
        .await
        .expect("body")
        .to_bytes()
        .to_vec();
    Res { status, etag, body }
}

/// Shorthand for a GET.
pub(super) async fn get(dir: &std::path::Path, uri: &str) -> Res {
    send(dir, Method::GET, uri, &[], Body::empty()).await
}

/// Creates a file over the API and returns its ETag.
pub(super) async fn create(dir: &std::path::Path, path: &str, body: &str) -> String {
    let r = send(
        dir,
        Method::PUT,
        &format!("/api/v1/files/{path}"),
        &[],
        body.to_owned(),
    )
    .await;
    assert_eq!(r.status, StatusCode::CREATED, "{}", r.text());
    r.etag.expect("etag")
}

/// Tree lists folders and files sorted, hiding dot entries and symlinks.
#[tokio::test]
async fn lists_tree() {
    let dir = temp_dir("files-tree");
    std::fs::create_dir_all(dir.join("pipelines/sub")).expect("dirs");
    std::fs::create_dir_all(dir.join(".git")).expect("git");
    std::fs::write(dir.join("pipelines/sub/a.yaml"), "abc").expect("w");
    std::fs::write(dir.join("smeltd.yaml"), "").expect("w");
    std::fs::write(dir.join(".env"), "x").expect("w");
    #[cfg(unix)]
    std::os::unix::fs::symlink("/etc", dir.join("etc")).expect("link");
    let r = get(&dir, "/api/v1/files").await;
    assert_eq!(r.status, StatusCode::OK);
    assert_eq!(
        r.json(),
        json!({ "files": [
            { "path": "pipelines", "kind": "folder" },
            { "path": "pipelines/sub", "kind": "folder" },
            { "path": "pipelines/sub/a.yaml", "kind": "file", "size": 3 },
            { "path": "smeltd.yaml", "kind": "file", "size": 0 },
        ] })
    );
}

/// Read returns raw content with an ETag; a matching If-None-Match is 304.
#[tokio::test]
async fn reads_with_etag() {
    let dir = temp_dir("files-read");
    let tag = create(&dir, "a/b.yaml", "name: x\n").await;
    let r = get(&dir, "/api/v1/files/a/b.yaml").await;
    assert_eq!((r.status, r.text()), (StatusCode::OK, "name: x\n".into()));
    assert_eq!(r.etag.as_deref(), Some(tag.as_str()));
    assert_eq!(tag.len(), 66, "sha256 hex in quotes");
    let r = send(
        &dir,
        Method::GET,
        "/api/v1/files/a/b.yaml",
        &[("if-none-match", &tag)],
        Body::empty(),
    )
    .await;
    assert_eq!(r.status, StatusCode::NOT_MODIFIED);
    assert_eq!(r.etag.as_deref(), Some(tag.as_str()));
    let r = send(
        &dir,
        Method::GET,
        "/api/v1/files/a/b.yaml",
        &[("if-none-match", "\"old\"")],
        Body::empty(),
    )
    .await;
    assert_eq!(r.status, StatusCode::OK);
    std::fs::write(dir.join("bin"), [0xff, 0xfe]).expect("w");
    let r = send(&dir, Method::GET, "/api/v1/files/bin", &[], Body::empty()).await;
    assert_eq!(r.body, vec![0xff, 0xfe]);
    for (uri, code) in [
        ("/api/v1/files/nope.yaml", "not_found"),
        ("/api/v1/files/a", "is_directory"),
        ("/api/v1/files/b.yaml/x", "not_found"),
        ("/api/v1/files/.git/config", "invalid_path"),
        ("/api/v1/files/a/../../etc/passwd", "invalid_path"),
    ] {
        assert_eq!(get(&dir, uri).await.code(), code, "{uri}");
    }
    let r = send(
        &dir,
        Method::GET,
        "/api/v1/files/a/b.yaml",
        &[("if-none-match", "bad")],
        Body::empty(),
    )
    .await;
    assert_eq!(r.status, StatusCode::OK, "a garbled tag matches nothing");
}

/// Overwrites need the current ETag; stale or missing ones are refused and
/// leave the file untouched.
#[tokio::test]
async fn writes_with_optimistic_concurrency() {
    let dir = temp_dir("files-write");
    let v1 = create(&dir, "p.yaml", "v1\n").await;
    let put = |hdr: Vec<(&'static str, String)>, body: &'static str| {
        let dir = dir.clone();
        async move {
            let h: Vec<(&str, &str)> = hdr.iter().map(|(k, v)| (*k, v.as_str())).collect();
            send(&dir, Method::PUT, "/api/v1/files/p.yaml", &h, body).await
        }
    };
    let r = put(vec![], "x").await;
    assert_eq!(
        (r.status, r.code()),
        (
            StatusCode::PRECONDITION_REQUIRED,
            "precondition_required".into()
        )
    );
    let r = put(vec![("if-match", v1.clone())], "v2\n").await;
    assert_eq!(r.status, StatusCode::OK, "{}", r.text());
    let v2 = r.etag.clone().expect("etag");
    assert_eq!(r.json(), json!({ "path": "p.yaml", "etag": v2, "size": 3 }));
    let r = put(vec![("if-match", v1.clone())], "lost update").await;
    assert_eq!(
        (r.status, r.code()),
        (
            StatusCode::PRECONDITION_FAILED,
            "precondition_failed".into()
        )
    );
    let r = put(vec![("if-match", "garbled".into())], "x").await;
    assert_eq!(r.status, StatusCode::PRECONDITION_FAILED);
    let r = put(vec![("if-none-match", "*".into())], "x").await;
    assert_eq!(r.status, StatusCode::PRECONDITION_FAILED);
    assert_eq!(
        put(vec![("if-match", "*".into())], "v3\n").await.status,
        StatusCode::OK
    );
    assert_eq!(
        std::fs::read_to_string(dir.join("p.yaml")).expect("r"),
        "v3\n"
    );
    // An edit outside the API changes the ETag too.
    std::fs::write(dir.join("p.yaml"), "editor\n").expect("w");
    let r = put(vec![("if-match", crate::files::store_etag("v3\n"))], "x").await;
    assert_eq!(r.status, StatusCode::PRECONDITION_FAILED);
    // Create-only and conditional writes on missing files.
    let r = send(
        &dir,
        Method::PUT,
        "/api/v1/files/new.yaml",
        &[("if-none-match", "*")],
        "n",
    )
    .await;
    assert_eq!(r.status, StatusCode::CREATED);
    let r = send(
        &dir,
        Method::PUT,
        "/api/v1/files/gone.yaml",
        &[("if-match", &v1)],
        "n",
    )
    .await;
    assert_eq!(r.status, StatusCode::PRECONDITION_FAILED);
    let r = send(&dir, Method::PUT, "/api/v1/files/pipelines", &[], "n").await;
    assert_eq!(
        r.status,
        StatusCode::CREATED,
        "missing folders are created: {}",
        r.text()
    );
    let r = send(&dir, Method::PUT, "/api/v1/files/pipelines/x", &[], "n").await;
    assert_eq!(r.code(), "invalid_path", "a folder in the path is a file");
    std::fs::create_dir(dir.join("d")).expect("dir");
    let r = send(&dir, Method::PUT, "/api/v1/files/d", &[], "n").await;
    assert_eq!(r.code(), "is_directory");
}

/// Writes keep the old file's permissions and leave no temp files behind.
#[cfg(unix)]
#[tokio::test]
async fn writes_atomically_keeping_mode() {
    use std::os::unix::fs::PermissionsExt;
    let dir = temp_dir("files-mode");
    std::fs::write(dir.join("run.sh"), "a").expect("w");
    std::fs::set_permissions(dir.join("run.sh"), std::fs::Permissions::from_mode(0o750))
        .expect("chmod");
    let tag = crate::files::store_etag("a");
    let r = send(
        &dir,
        Method::PUT,
        "/api/v1/files/run.sh",
        &[("if-match", &tag)],
        "b",
    )
    .await;
    assert_eq!(r.status, StatusCode::OK);
    let mode = std::fs::metadata(dir.join("run.sh"))
        .expect("m")
        .permissions()
        .mode();
    assert_eq!(mode & 0o777, 0o750);
    let names: Vec<_> = std::fs::read_dir(&dir)
        .expect("ls")
        .map(|e| e.expect("e").file_name().to_string_lossy().into_owned())
        .collect();
    assert_eq!(
        names.iter().filter(|n| !n.starts_with('.')).count(),
        1,
        "{names:?}"
    );
}

/// Symlinks can't be used to reach files outside the project.
#[cfg(unix)]
#[tokio::test]
async fn refuses_symlink_escape() {
    let dir = temp_dir("files-escape");
    let outside = temp_dir("files-outside");
    std::fs::write(outside.join("secret"), "s").expect("w");
    std::os::unix::fs::symlink(&outside, dir.join("out")).expect("link");
    let r = get(&dir, "/api/v1/files/out/secret").await;
    assert_eq!(
        (r.status, r.code()),
        (StatusCode::FORBIDDEN, "forbidden".into()),
        "{}",
        r.text()
    );
    let r = send(&dir, Method::PUT, "/api/v1/files/out/new", &[], "x").await;
    assert_eq!(r.status, StatusCode::FORBIDDEN);
    assert!(!outside.join("new").exists());
}

/// Two saves made from the same read: exactly one wins, the other gets 412,
/// so no update is lost.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_saves_lose_nothing() {
    let dir = temp_dir("files-race");
    let tag = create(&dir, "p.yaml", "base").await;
    let app = app_in(&dir);
    let mut jobs = Vec::new();
    for i in 0..8 {
        let (app, tag) = (app.clone(), tag.clone());
        jobs.push(tokio::spawn(async move {
            let req = Request::put("/api/v1/files/p.yaml")
                .header("if-match", tag)
                .body(Body::from(format!("writer {i}")))
                .expect("request");
            app.oneshot(req).await.expect("infallible").status()
        }));
    }
    let mut ok = 0;
    for j in jobs {
        match j.await.expect("join") {
            StatusCode::OK => ok += 1,
            s => assert_eq!(s, StatusCode::PRECONDITION_FAILED),
        }
    }
    assert_eq!(ok, 1);
}
