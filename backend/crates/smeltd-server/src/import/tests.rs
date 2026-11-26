//! Import routes through the router: multipart uploads, preview, apply,
//! conflicts, limits and bad forms.

use std::io::Write;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use http_body_util::BodyExt;
use serde_json::Value;
use tower::ServiceExt;

use super::*;
use crate::test_util::temp_dir;

/// Boundary of every test form.
const BOUNDARY: &str = "smeltd-test-boundary";

/// A pipeline with one placeholder-free step and a database connection.
const KTR: &str = "<transformation><info><name>Load</name></info>\
    <connection><name>db</name><type>POSTGRESQL</type><server>h</server>\
    <database>d</database><password>x</password></connection>\
    <step><name>a</name><type>Dummy</type></step></transformation>";

/// A workflow with only a start entry.
const KJB: &str = "<job><name>Main</name><entries>\
    <entry><name>Start</name><type>SPECIAL</type><start>Y</start></entry>\
    </entries></job>";

/// One part of a test form.
enum Part<'a> {
    /// A file field named `file`.
    File(&'a str, &'a [u8]),
    /// A text field.
    Text(&'a str, &'a str),
}

/// A `multipart/form-data` body holding `parts`.
fn form(parts: &[Part<'_>]) -> Vec<u8> {
    let mut b = Vec::new();
    for p in parts {
        write!(b, "--{BOUNDARY}\r\n").expect("write");
        match p {
            Part::File(name, bytes) => {
                write!(
                    b,
                    "Content-Disposition: form-data; name=\"file\"; filename=\"{name}\"\r\n\
                     Content-Type: application/octet-stream\r\n\r\n"
                )
                .expect("write");
                b.extend_from_slice(bytes);
            }
            Part::Text(name, value) => {
                write!(
                    b,
                    "Content-Disposition: form-data; name=\"{name}\"\r\n\r\n{value}"
                )
                .expect("write");
            }
        }
        b.extend_from_slice(b"\r\n");
    }
    write!(b, "--{BOUNDARY}--\r\n").expect("write");
    b
}

/// A test project folder and the router serving it with `limits`.
struct Project {
    /// The folder.
    dir: std::path::PathBuf,
    /// Upload limits.
    limits: ImportLimits,
}

impl Project {
    /// A fresh project named after the test, default limits.
    fn new(name: &str) -> Self {
        Self {
            dir: temp_dir(&format!("import-{name}")),
            limits: ImportLimits::default(),
        }
    }

    /// Posts `body` to `/api/v1/import/{route}` as a form (or with
    /// `content_type` when given) and returns status and JSON body.
    async fn post_raw(
        &self,
        route: &str,
        content_type: &str,
        body: Vec<u8>,
    ) -> (StatusCode, Value) {
        let project = crate::Project::open(&self.dir).expect("project");
        let files = crate::files::Files::open(&project.dir).expect("files");
        let app = crate::router(
            crate::test_util::empty_store(),
            Arc::new(project),
            Arc::new(files),
            "git".into(),
            Arc::default(),
            Arc::new(crate::auth::Auth::new(crate::test_util::no_users())),
            self.limits,
        );
        let req = Request::post(format!("/api/v1/import/{route}"))
            .header("content-type", content_type)
            .body(Body::from(body))
            .expect("request");
        let res = app.oneshot(req).await.expect("infallible");
        let status = res.status();
        let bytes = res.into_body().collect().await.expect("body").to_bytes();
        (
            status,
            serde_json::from_slice(&bytes).unwrap_or(Value::Null),
        )
    }

    /// Posts the form of `parts` to `/api/v1/import/{route}`.
    async fn post(&self, route: &str, parts: &[Part<'_>]) -> (StatusCode, Value) {
        let ct = format!("multipart/form-data; boundary={BOUNDARY}");
        self.post_raw(route, &ct, form(parts)).await
    }

    /// The project file `path`, `None` when missing.
    fn read(&self, path: &str) -> Option<String> {
        std::fs::read_to_string(self.dir.join(path)).ok()
    }
}

/// Paths of the `files` of an answer.
fn paths(b: &Value) -> Vec<&str> {
    b["files"]
        .as_array()
        .expect("files")
        .iter()
        .map(|f| f["path"].as_str().expect("path"))
        .collect()
}

/// Preview converts, checks and reports, and writes nothing.
#[tokio::test]
async fn preview_writes_nothing() {
    let p = Project::new("preview");
    let parts = [
        Part::File("etl/Load.ktr", KTR.as_bytes()),
        Part::File("Main.kjb", KJB.as_bytes()),
    ];
    let (status, b) = p.post("preview", &parts).await;
    assert_eq!(status, StatusCode::OK, "{b}");
    assert_eq!(
        paths(&b),
        [
            "etl/load.pipeline.yaml",
            "main.workflow.yaml",
            "connections/db.yaml"
        ]
    );
    let load = &b["files"][0];
    assert_eq!(load["kind"], "pipeline");
    assert_eq!(load["source"], "etl/Load.ktr");
    assert_eq!(load["exists"], false);
    assert!(
        load["content"]
            .as_str()
            .expect("content")
            .contains("apiVersion: smeltd/v1")
    );
    assert_eq!(load["issues"], serde_json::json!([]), "{b}");
    assert_eq!(b["files"][2]["kind"], "connection");
    let codes: Vec<&str> = b["report"]
        .as_array()
        .expect("report")
        .iter()
        .filter_map(|e| e["code"].as_str())
        .collect();
    assert!(codes.contains(&"secret_reference"), "{codes:?}");
    assert!(p.read("etl/load.pipeline.yaml").is_none());
    assert!(p.read("connections/db.yaml").is_none());
}

/// A folder puts definitions under it; connections stay at the root.
/// Files already in the project are flagged.
#[tokio::test]
async fn preview_folder_and_exists() {
    let p = Project::new("folder");
    std::fs::create_dir_all(p.dir.join("connections")).expect("dir");
    std::fs::write(p.dir.join("connections/db.yaml"), "type: postgres\n").expect("write");
    let parts = [
        Part::File("Load.ktr", KTR.as_bytes()),
        Part::Text("folder", " /imported/ "),
    ];
    let (status, b) = p.post("preview", &parts).await;
    assert_eq!(status, StatusCode::OK, "{b}");
    assert_eq!(
        paths(&b),
        ["imported/load.pipeline.yaml", "connections/db.yaml"]
    );
    assert_eq!(b["files"][0]["exists"], false);
    assert_eq!(b["files"][1]["exists"], true);
}

/// Apply writes every file; a second apply conflicts and writes nothing;
/// `overwrite` replaces and keeps the old content as a revision.
#[tokio::test]
async fn apply_writes_and_conflicts() {
    let p = Project::new("apply");
    let parts = [Part::File("Load.ktr", KTR.as_bytes())];
    let (status, b) = p.post("apply", &parts).await;
    assert_eq!(status, StatusCode::CREATED, "{b}");
    assert_eq!(paths(&b), ["load.pipeline.yaml", "connections/db.yaml"]);
    assert!(b["files"][0]["etag"].is_string(), "{b}");
    assert!(b["report"].is_array(), "{b}");
    let first = p.read("load.pipeline.yaml").expect("written");
    assert!(first.contains("kind: Pipeline"), "{first}");
    assert!(p.read("connections/db.yaml").is_some());

    std::fs::write(p.dir.join("load.pipeline.yaml"), "edited\n").expect("edit");
    std::fs::remove_file(p.dir.join("connections/db.yaml")).expect("rm");
    let (status, b) = p.post("apply", &parts).await;
    assert_eq!(status, StatusCode::CONFLICT, "{b}");
    assert_eq!(b["error"]["code"], "already_exists");
    let msg = b["error"]["message"].as_str().expect("message");
    assert!(msg.contains("load.pipeline.yaml"), "{msg}");
    assert!(!msg.contains("connections/db.yaml"), "{msg}");
    assert_eq!(p.read("load.pipeline.yaml").as_deref(), Some("edited\n"));
    assert!(p.read("connections/db.yaml").is_none(), "nothing written");

    let parts = [
        Part::File("Load.ktr", KTR.as_bytes()),
        Part::Text("overwrite", "true"),
    ];
    let (status, b) = p.post("apply", &parts).await;
    assert_eq!(status, StatusCode::CREATED, "{b}");
    assert_eq!(p.read("load.pipeline.yaml"), Some(first));
    assert!(p.read("connections/db.yaml").is_some());
}

/// A ZIP upload is unpacked.
#[tokio::test]
async fn zip_upload() {
    let p = Project::new("zip");
    let mut buf = std::io::Cursor::new(Vec::new());
    {
        let mut z = zip_writer(&mut buf);
        z.start_file("jobs/Main.kjb", zip_options()).expect("start");
        z.write_all(KJB.as_bytes()).expect("write");
        z.finish().expect("finish");
    }
    let bytes = buf.into_inner();
    let (status, b) = p.post("preview", &[Part::File("all.zip", &bytes)]).await;
    assert_eq!(status, StatusCode::OK, "{b}");
    assert_eq!(paths(&b), ["jobs/main.workflow.yaml"]);
}

/// A ZIP writer over `buf`.
fn zip_writer(buf: &mut std::io::Cursor<Vec<u8>>) -> zip::ZipWriter<&mut std::io::Cursor<Vec<u8>>> {
    zip::ZipWriter::new(buf)
}

/// Stored entries: no compression needed for a test.
fn zip_options() -> zip::write::SimpleFileOptions {
    zip::write::SimpleFileOptions::default().compression_method(zip::CompressionMethod::Stored)
}

/// Uploads the importer refuses as a whole, and forms that are wrong.
#[tokio::test]
async fn bad_uploads() {
    let p = Project::new("bad");
    let (status, b) = p.post("preview", &[]).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{b}");
    assert_eq!(b["error"]["code"], "invalid_upload");
    assert!(
        b["error"]["message"]
            .as_str()
            .expect("m")
            .starts_with("Choose at least one")
    );

    let (status, b) = p.post("preview", &[Part::File("a.txt", b"x")]).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{b}");
    assert_eq!(b["error"]["code"], "invalid_upload");

    let (status, b) = p
        .post("preview", &[Part::File("a.ktr", b"<transformation")])
        .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{b}");
    assert!(b["error"]["issues"][0]["detail"].is_string(), "{b}");

    let (status, b) = p.post("preview", &[Part::File("a.xml", b"<other/>")]).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{b}");
    assert_eq!(b["error"]["code"], "invalid_upload");

    let mut buf = std::io::Cursor::new(Vec::new());
    {
        let mut z = zip_writer(&mut buf);
        z.start_file("readme.txt", zip_options()).expect("start");
        z.write_all(b"hi").expect("write");
        z.finish().expect("finish");
    }
    let bytes = buf.into_inner();
    let (status, b) = p.post("preview", &[Part::File("e.zip", &bytes)]).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{b}");
    assert_eq!(b["error"]["code"], "nothing_to_import");

    let parts = [Part::File("a.ktr", KTR.as_bytes()), Part::Text("what", "1")];
    let (status, b) = p.post("preview", &parts).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{b}");
    assert!(
        b["error"]["message"]
            .as_str()
            .expect("m")
            .contains("\"what\""),
        "{b}"
    );

    let parts = [
        Part::File("a.ktr", KTR.as_bytes()),
        Part::Text("overwrite", "yes"),
    ];
    let (status, b) = p.post("apply", &parts).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{b}");
    assert!(
        b["error"]["message"]
            .as_str()
            .expect("m")
            .contains("overwrite"),
        "{b}"
    );

    let parts = [
        Part::File("a.ktr", KTR.as_bytes()),
        Part::Text("folder", "../x"),
    ];
    let (status, b) = p.post("preview", &parts).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{b}");
    assert_eq!(b["error"]["code"], "invalid_path");

    let (status, b) = p
        .post_raw("preview", "application/json", b"{}".to_vec())
        .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{b}");
    assert_eq!(b["error"]["code"], "invalid_upload");

    let ct = format!("multipart/form-data; boundary={BOUNDARY}");
    let broken = format!(
        "--{BOUNDARY}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"a.ktr\"\r\n\r\nabc"
    );
    let (status, b) = p.post_raw("preview", &ct, broken.into_bytes()).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{b}");
    assert_eq!(b["error"]["code"], "invalid_upload");
}

/// Uploads over the limits answer 413.
#[tokio::test]
async fn limits() {
    let mut p = Project::new("limits");
    p.limits = ImportLimits {
        max_files: 1,
        max_bytes: 1 << 20,
    };
    let parts = [
        Part::File("a.ktr", KTR.as_bytes()),
        Part::File("b.kjb", KJB.as_bytes()),
    ];
    let (status, b) = p.post("preview", &parts).await;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE, "{b}");
    assert_eq!(b["error"]["code"], "too_large");

    p.limits = ImportLimits {
        max_files: 10,
        max_bytes: 0,
    };
    let big = vec![b' '; 2 * FORM_OVERHEAD as usize];
    let (status, b) = p.post("preview", &[Part::File("a.ktr", &big)]).await;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE, "{b}");
    assert_eq!(b["error"]["code"], "too_large");
}

/// Folder values and where files land.
#[test]
fn folder_and_place() {
    assert_eq!(folder("").expect("root"), "");
    assert_eq!(folder(" / ").expect("root"), "");
    assert_eq!(folder("/a/b/").expect("a/b"), "a/b");
    assert!(folder(".git").is_err());
    assert_eq!(place("", ImportFileKind::Pipeline, "p.yaml"), "p.yaml");
    assert_eq!(place("x", ImportFileKind::Workflow, "w.yaml"), "x/w.yaml");
    assert_eq!(
        place("x", ImportFileKind::Connection, "connections/c.yaml"),
        "connections/c.yaml"
    );
}
