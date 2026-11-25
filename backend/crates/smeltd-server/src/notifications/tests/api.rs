//! Notification files through the API: list, read, save, delete, test.

use axum::http::{Method, StatusCode};
use serde_json::json;

use super::hook::Hook;
use crate::test_server::Server;

/// A Slack webhook to `url` sent on failures of `paths`.
fn slack(url: &str) -> serde_json::Value {
    json!({
        "on": ["failed"],
        "channel": { "type": "webhook", "url": url, "format": "slack" },
    })
}

/// Notifications list by name with what they last sent; reading one gives
/// its ETag and problems with lines; a bad file lists with `ok: false`.
#[tokio::test]
async fn lists_and_reads() {
    let s = Server::new("notif-read");
    let (status, b) = s.get("/api/v1/notifications").await;
    assert_eq!(status, StatusCode::OK, "{b}");
    assert_eq!(b, json!({ "notifications": [] }));
    s.write(
        "notifications/ops.yaml",
        "channel:\n  type: webhook\n  url: https://example.com/h\n",
    );
    s.write("notifications/bad.yaml", "channel:\n  type: pager\n");
    s.write(
        ".smeltd/notifications/ops.json",
        r#"{"sent_at":"2026-01-01T00:00:00Z","ok":true,"event":"failed","run_id":"r1"}"#,
    );
    let (_, b) = s.get("/api/v1/notifications").await;
    let rows = b["notifications"].as_array().expect("rows");
    let names: Vec<_> = rows.iter().map(|r| r["name"].clone()).collect();
    assert_eq!(names, [json!("bad"), json!("ops")]);
    assert_eq!(rows[0]["ok"], false);
    assert!(rows[0]["notification"].is_null(), "{b}");
    assert_eq!(rows[0]["last"], json!({}));
    assert_eq!(rows[1]["ok"], true);
    assert_eq!(
        rows[1]["notification"]["channel"]["url"], "https://example.com/h",
        "{b}"
    );
    assert_eq!(rows[1]["last"]["run_id"], "r1");

    let (status, b) = s.get("/api/v1/notifications/ops").await;
    assert_eq!(status, StatusCode::OK, "{b}");
    assert!(b["etag"].is_string(), "{b}");
    assert_eq!(b["problems"], json!([]));
    assert_eq!(b["last"]["ok"], true);
    let (_, b) = s.get("/api/v1/notifications/bad").await;
    assert!(
        !b["problems"].as_array().expect("problems").is_empty(),
        "{b}"
    );
    let (status, _) = s.get("/api/v1/notifications/none").await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, _) = s.get("/api/v1/notifications/-x").await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
}

/// Saving writes YAML that reads back the same; replacing and deleting
/// need the ETag; deleting also forgets what it sent; a plain password is
/// refused without being echoed.
#[tokio::test]
async fn saves_and_deletes() {
    let s = Server::new("notif-save");
    let uri = "/api/v1/notifications/ops";
    let body = slack("${secret:SLACK_URL}");
    let (status, b) = s.send(Method::PUT, uri, Some(&body), None).await;
    assert_eq!(status, StatusCode::CREATED, "{b}");
    let etag = b["etag"].as_str().expect("etag").to_owned();
    let text = s.read("notifications/ops.yaml");
    assert!(text.contains("format: slack"), "{text}");
    let (_, b) = s.get(uri).await;
    // Defaults (`on: [failed]`, `enabled: true`) are left out.
    assert_eq!(
        b["notification"],
        json!({
            "channel": { "type": "webhook", "url": "${secret:SLACK_URL}", "format": "slack" },
        }),
        "{b}"
    );

    let (status, _) = s.send(Method::PUT, uri, Some(&body), None).await;
    assert_eq!(status, StatusCode::PRECONDITION_REQUIRED);
    let (status, b) = s.send(Method::PUT, uri, Some(&body), Some(&etag)).await;
    assert_eq!(status, StatusCode::OK, "{b}");
    let etag = b["etag"].as_str().expect("etag").to_owned();

    let leaky = json!({ "channel": { "type": "email",
        "server": { "host": "smtp.example.com", "user": "me", "password": "hunter2" },
        "from": "a@example.com", "to": ["b@example.com"] } });
    let (status, b) = s.send(Method::PUT, uri, Some(&leaky), Some(&etag)).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{b}");
    assert_eq!(b["error"]["code"], "invalid_notification");
    assert!(!b.to_string().contains("hunter2"), "{b}");
    let (status, _) = s
        .send(Method::PUT, uri, Some(&json!({"on": 1})), None)
        .await;
    assert!(status.is_client_error());

    s.write(".smeltd/notifications/ops.json", r#"{"ok":true}"#);
    let (status, _) = s.send(Method::DELETE, uri, None, Some(&etag)).await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    assert!(!s.dir.join(".smeltd/notifications/ops.json").exists());
    let (status, _) = s.get(uri).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

/// A test send posts about a made-up run and reports whether it got
/// through; an unreachable service or a missing secret is an answer, not
/// an error, and a broken notification is a 422.
#[tokio::test]
async fn test_send() {
    let s = Server::with_secret("notif-test", "HOOK_TOKEN", "t0k3n");
    let hook = Hook::start(200).await;
    let mut n = slack(&hook.url);
    n["channel"]["headers"] = json!({ "Authorization": "Bearer ${secret:HOOK_TOKEN}" });
    let (status, b) = s
        .post(
            "/api/v1/notifications/test",
            &json!({ "notification": n, "event": "succeeded" }),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{b}");
    assert_eq!(b, json!({ "ok": true }));
    let got = hook.received().await;
    assert_eq!(got.len(), 1);
    assert_eq!(got[0].auth, "Bearer t0k3n");
    let text = got[0].body["text"].as_str().expect("text");
    assert!(text.contains("succeeded"), "{text}");

    let down = Hook::start(500).await;
    let (_, b) = s
        .post(
            "/api/v1/notifications/test",
            &json!({ "notification": slack(&down.url) }),
        )
        .await;
    assert_eq!(b["ok"], false);
    assert_eq!(b["error"], "The webhook answered HTTP 500.");

    let (_, b) = s
        .post(
            "/api/v1/notifications/test",
            &json!({ "notification": slack("${secret:NOPE}") }),
        )
        .await;
    assert_eq!(b["ok"], false);
    assert!(b["error"].as_str().unwrap_or("").contains("NOPE"), "{b}");

    let bad = json!({ "channel": { "type": "webhook", "url": "" } });
    let (status, _) = s
        .post(
            "/api/v1/notifications/test",
            &json!({ "notification": bad }),
        )
        .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
}
