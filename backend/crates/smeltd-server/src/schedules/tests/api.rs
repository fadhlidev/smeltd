//! Schedule files through the API: list, read, save, delete, preview.

use axum::http::{Method, StatusCode};
use serde_json::json;

use super::schedule_yaml;
use crate::test_server::Server;
use crate::test_util::PIPELINE;

/// A project with `p.pipeline.yaml` and the environment `prod`.
fn project(name: &str) -> Server {
    let s = Server::new(name);
    s.write("p.pipeline.yaml", PIPELINE);
    s.write("env/prod.yaml", "ROWS: 1\n");
    s
}

/// Schedules list by name with their next fires; reading one gives its
/// ETag and problems with lines; a bad file lists with `ok: false`.
#[tokio::test]
async fn lists_and_reads() {
    let s = project("sched-read");
    let (status, b) = s.get("/api/v1/schedules").await;
    assert_eq!(status, StatusCode::OK, "{b}");
    assert_eq!(b, json!({ "schedules": [] }));
    s.write(
        "schedules/nightly.yaml",
        &schedule_yaml("0 2 * * *", "timezone: Asia/Jakarta\n"),
    );
    s.write(
        "schedules/bad.yaml",
        &schedule_yaml("0 2 * * *", "nope: 1\n"),
    );
    s.write("schedules/odd.yaml", &schedule_yaml("61 * * * *", ""));
    s.write(
        "schedules/off.yaml",
        &schedule_yaml("@daily", "enabled: false\n"),
    );
    let (_, b) = s.get("/api/v1/schedules").await;
    let rows = b["schedules"].as_array().expect("rows");
    let names: Vec<_> = rows
        .iter()
        .map(|r| r["name"].as_str().unwrap_or(""))
        .collect();
    assert_eq!(names, ["bad", "nightly", "odd", "off"]);
    assert_eq!(rows[0]["ok"], false);
    assert!(rows[0]["schedule"].is_null(), "{b}");
    let nightly = &rows[1];
    assert_eq!(nightly["ok"], true);
    assert_eq!(nightly["schedule"]["timezone"], "Asia/Jakarta");
    assert_eq!(nightly["next_runs"].as_array().map(Vec::len), Some(5));
    let first = nightly["next_runs"][0].as_str().expect("time");
    assert!(first.ends_with("T02:00:00+07:00"), "{first}");
    assert_eq!(nightly["description"], "At 02:00.");
    assert_eq!(nightly["last"], json!({}));
    assert_eq!(rows[2]["ok"], false, "{b}");
    assert_eq!(rows[2]["next_runs"], json!([]));
    assert_eq!(rows[3]["ok"], true);
    assert_eq!(
        rows[3]["next_runs"],
        json!([]),
        "a disabled one never fires"
    );

    let (status, b) = s.get("/api/v1/schedules/nightly").await;
    assert_eq!(status, StatusCode::OK, "{b}");
    assert!(b["etag"].is_string(), "{b}");
    assert_eq!(b["problems"], json!([]));
    let (_, b) = s.get("/api/v1/schedules/bad").await;
    assert_eq!(b["problems"][0]["location"]["line"], 3, "{b}");
    let (_, b) = s.get("/api/v1/schedules/odd").await;
    assert_eq!(b["problems"][0]["location"]["path"], "cron", "{b}");
    let (status, _) = s.get("/api/v1/schedules/none").await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, _) = s.get("/api/v1/schedules/-x").await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
}

/// Saving writes YAML the scheduler reads; replacing and deleting need the
/// ETag; deleting also forgets the schedule's state.
#[tokio::test]
async fn saves_and_deletes() {
    let s = project("sched-save");
    let uri = "/api/v1/schedules/nightly";
    let body = json!({
        "path": "p.pipeline.yaml",
        "cron": "0 2 * * *",
        "timezone": "Asia/Jakarta",
        "env": "prod",
        "params": { "DAY": "yesterday" },
        "timeout": "1h",
        "overlap": "queue",
        "misfire": "skip",
    });
    let (status, made) = s.send(Method::PUT, uri, Some(&body), None).await;
    assert_eq!(status, StatusCode::CREATED, "{made}");
    let (_, read) = s.get(uri).await;
    assert_eq!(read["schedule"], body);
    assert_eq!(read["etag"], made["etag"]);
    let text = s.read("schedules/nightly.yaml");
    assert!(text.contains("overlap: queue"), "{text}");

    let (status, _) = s.send(Method::PUT, uri, Some(&body), None).await;
    assert_eq!(status, StatusCode::PRECONDITION_REQUIRED);
    let tag = made["etag"].as_str().expect("etag");
    let plain = json!({ "path": "p.pipeline.yaml", "cron": "@hourly" });
    let (status, b) = s.send(Method::PUT, uri, Some(&plain), Some(tag)).await;
    assert_eq!(status, StatusCode::OK, "{b}");
    assert_eq!(
        s.read("schedules/nightly.yaml"),
        "path: p.pipeline.yaml\ncron: \"@hourly\"\n"
    );

    std::fs::create_dir_all(s.dir.join(".smeltd/schedules")).expect("dir");
    std::fs::write(s.dir.join(".smeltd/schedules/nightly.json"), "{}").expect("state");
    let (status, _) = s.send(Method::DELETE, uri, None, None).await;
    assert_eq!(status, StatusCode::PRECONDITION_REQUIRED);
    let tag = b["etag"].as_str().expect("etag");
    let (status, _) = s.send(Method::DELETE, uri, None, Some(tag)).await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    assert!(!s.dir.join("schedules/nightly.yaml").exists());
    assert!(!s.dir.join(".smeltd/schedules/nightly.json").exists());
}

/// A schedule that can't fire as written is refused with every problem
/// at its key, and nothing is written.
#[tokio::test]
async fn refuses_broken_schedules() {
    let s = project("sched-bad");
    let bad = json!({
        "path": "missing.pipeline.yaml",
        "cron": "not cron",
        "timezone": "Mars/Base",
        "env": "staging",
        "timeout": "0s",
    });
    let (status, b) = s
        .send(Method::PUT, "/api/v1/schedules/x", Some(&bad), None)
        .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{b}");
    assert_eq!(b["error"]["code"], "invalid_schedule");
    let mut keys: Vec<_> = b["error"]["issues"]
        .as_array()
        .expect("issues")
        .iter()
        .map(|d| d["location"]["path"].as_str().unwrap_or("").to_owned())
        .collect();
    keys.sort();
    assert_eq!(keys, ["cron", "env", "path", "timeout", "timezone"], "{b}");
    assert!(!s.dir.join("schedules/x.yaml").exists());

    let wrong = json!({ "path": "notes.txt", "cron": "" });
    let (status, b) = s
        .send(Method::PUT, "/api/v1/schedules/x", Some(&wrong), None)
        .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{b}");
    assert_eq!(
        b["error"]["issues"].as_array().map(Vec::len),
        Some(2),
        "{b}"
    );
    let unknown = json!({ "path": "p.pipeline.yaml", "cron": "@daily", "when": 1 });
    let (status, _) = s
        .send(Method::PUT, "/api/v1/schedules/x", Some(&unknown), None)
        .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    let good = json!({ "path": "p.pipeline.yaml", "cron": "@daily" });
    let (status, _) = s
        .send(Method::PUT, "/api/v1/schedules/a.b", Some(&good), None)
        .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
}

/// Preview lists fires after `from` in the zone, capped, and explains
/// bad input.
#[tokio::test]
async fn previews_patterns() {
    let s = Server::new("sched-preview");
    let uri = "/api/v1/schedules/preview";
    let body = json!({
        "cron": "30 9 * * 1-5",
        "timezone": "Asia/Jakarta",
        "from": "2026-11-27T00:00:00Z",
        "count": 2,
    });
    let (status, b) = s.post(uri, &body).await;
    assert_eq!(status, StatusCode::OK, "{b}");
    assert_eq!(
        b["next_runs"],
        json!(["2026-11-27T09:30:00+07:00", "2026-11-30T09:30:00+07:00"])
    );
    assert!(
        b["description"]
            .as_str()
            .is_some_and(|d| d.contains("09:30")),
        "{b}"
    );
    let (_, b) = s
        .post(uri, &json!({ "cron": "* * * * *", "count": 9999 }))
        .await;
    assert_eq!(b["next_runs"].as_array().map(Vec::len), Some(500));
    let (_, b) = s.post(uri, &json!({ "cron": "@daily" })).await;
    assert_eq!(b["next_runs"].as_array().map(Vec::len), Some(5));
    assert!(
        b["next_runs"][0]
            .as_str()
            .is_some_and(|t| t.ends_with("T00:00:00+00:00")),
        "{b}"
    );

    let (status, b) = s
        .post(uri, &json!({ "cron": "@daily", "from": "soon" }))
        .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(b["error"]["issues"][0]["location"]["path"], "from", "{b}");
    let (status, b) = s.post(uri, &json!({ "cron": "0 0 31 2 *" })).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{b}");
    assert!(
        b["error"]["message"]
            .as_str()
            .is_some_and(|m| m.contains("never")),
        "{b}"
    );
}
