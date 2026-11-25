//! Sending when runs end: the right notifications go, the outcome is kept,
//! email goes through an SMTP server.

use std::sync::Arc;

use serde_json::json;
use smeltd_engine::secrets::StoreLocation;
use smeltd_spec::notification::{Event, Notification};

use super::hook::Hook;
use super::render::{detail, secrets};
use crate::files::Files;
use crate::notifications::notifier::{deliver, last_sent};
use crate::notifications::{Deliveries, Facts, Notifier};
use crate::runs::Runs;
use crate::runs::tests::{Server, inline, pipeline};
use crate::test_util::empty_store;

/// A notifier for the project in `s`, reading secrets from `store`.
fn notifier(s: &Server, store: StoreLocation) -> Arc<Notifier> {
    let files = Arc::new(Files::open(&s.dir).expect("files"));
    Notifier::new(s.dir.clone(), files, store)
}

/// A notification from JSON.
fn parse(v: serde_json::Value) -> Notification {
    serde_json::from_value(v).expect("notification")
}

/// A finished run tells the notifications that want it, through the run
/// registry's hook, and each outcome is kept; others stay quiet.
#[tokio::test]
async fn sends_when_runs_end() {
    let mut s = Server::new("notif-runs");
    let ok = Hook::start(200).await;
    let down = Hook::start(503).await;
    let other = Hook::start(200).await;
    let hook = |url: &str, on: &str| {
        format!("on: [{on}]\nchannel:\n  type: webhook\n  url: {url}\n  format: text\n")
    };
    s.write("notifications/ok.yaml", &hook(&ok.url, "succeeded"));
    s.write("notifications/down.yaml", &hook(&down.url, "succeeded"));
    s.write("notifications/fail.yaml", &hook(&other.url, "failed"));
    s.write(
        "notifications/off.yaml",
        &format!("{}enabled: false\n", hook(&other.url, "succeeded")),
    );
    s.write("notifications/broken.yaml", "nope: 1\n");
    let n = notifier(&s, empty_store());
    s.runs = Arc::new(Runs::default().with_on_finish(n.hook()));
    s.run(&inline(&pipeline("2"))).await;
    n.wait().await;

    let got = ok.received().await;
    assert_eq!(got.len(), 1);
    assert_eq!(got[0].kind, "text/plain; charset=utf-8");
    let text = got[0].body.as_str().expect("text");
    assert!(text.starts_with("pipeline \"p\" succeeded in "), "{text}");
    assert_eq!(down.received().await.len(), 1);
    assert!(other.received().await.is_empty());

    let d = Deliveries::new(&s.dir);
    let last = d.read("ok");
    assert_eq!(last.ok, Some(true));
    assert_eq!(last.event.as_deref(), Some("succeeded"));
    assert!(last.run_id.is_some() && last.sent_at.is_some());
    let last = d.read("down");
    assert_eq!(last.ok, Some(false));
    assert_eq!(
        last.error.as_deref(),
        Some("The webhook answered HTTP 503.")
    );
    assert_eq!(d.read("fail"), Default::default());
    assert_eq!(d.read("off"), Default::default());
}

/// A project without notifications, or with a blocked state folder, still
/// finishes its sends quietly.
#[tokio::test]
async fn quiet_without_notifications() {
    let s = Server::new("notif-none");
    let n = notifier(&s, empty_store());
    n.notify(&Facts::of(&detail("failed")).expect("ended"))
        .await;
    let hook = Hook::start(200).await;
    s.write(
        "notifications/a.yaml",
        &format!("channel: {{ type: webhook, url: \"{}\" }}\n", hook.url),
    );
    s.write(".smeltd", "a file where the folder goes");
    n.notify(&Facts::of(&detail("failed")).expect("ended"))
        .await;
    assert_eq!(hook.received().await.len(), 1);
    let bad_store = StoreLocation {
        file: s.dir.join("store.json"),
        key_file: s.dir.join("none.key"),
        key: None,
    };
    std::fs::write(&bad_store.file, "not a store").expect("write");
    let n = notifier(&s, bad_store);
    let e = n
        .send(
            &parse(json!({ "channel": { "type": "webhook", "url": hook.url } })),
            "a",
            &Facts::sample(Event::Failed),
        )
        .await
        .expect_err("store");
    assert!(e.starts_with("Can't open the secret store"), "{e}");
}

/// Custom JSON bodies, headers and URLs are filled in; secret values in
/// errors read `***`; an unreachable service is an error.
#[tokio::test]
async fn webhook_details() {
    let hook = Hook::start(200).await;
    let facts = Facts::of(&detail("failed")).expect("ended");
    let sec = secrets(&[("PHONE", "62811"), ("HOST", "127.0.0.1:1")]);
    let n = parse(json!({ "channel": { "type": "webhook", "url": hook.url,
        "headers": { "Authorization": "Key ${secret:PHONE}" },
        "body": { "to": "${secret:PHONE}", "msg": "${run.name} ${run.status}", "n": 1 } } }));
    deliver(&n, "wa", &facts, &sec).await.expect("sent");
    let got = hook.received().await;
    assert_eq!(got[0].kind, "application/json");
    assert_eq!(got[0].auth, "Key 62811");
    assert_eq!(
        got[0].body,
        json!({ "to": "62811", "msg": "load failed", "n": 1 })
    );

    let n = parse(json!({ "channel": { "type": "webhook",
        "url": "http://${secret:HOST}/x", "timeout": "2s" } }));
    let e = deliver(&n, "x", &facts, &sec).await.expect_err("down");
    assert!(e.starts_with("Could not reach the webhook"), "{e}");
    assert!(!e.contains("127.0.0.1:1"), "{e}");
    for bad in [
        json!({ "url": "${secret:NOPE}" }),
        json!({ "url": hook.url, "headers": { "A": "${secret:NOPE}" } }),
        json!({ "url": hook.url, "body": { "a": "${secret:NOPE}" } }),
    ] {
        let mut ch = bad;
        ch["type"] = json!("webhook");
        let n = parse(json!({ "channel": ch }));
        assert!(deliver(&n, "x", &facts, &sec).await.is_err());
    }
    let state = last_sent(&facts, Err("x".into()));
    assert_eq!(state.event.as_deref(), Some("failed"));
    assert_eq!(state.error.as_deref(), Some("x"));
}

/// Email settings reach the mail sender (which has its own tests against
/// a real SMTP server): every security mode, filled texts, and a server
/// that can't be reached is an error hiding the password.
#[tokio::test]
async fn email_details() {
    let facts = Facts::of(&detail("cancelled")).expect("ended");
    let sec = secrets(&[("PW", "pa55word"), ("TO", "ops@example.com")]);
    for (security, subject) in [
        ("none", json!("${run.name} pa55word")),
        ("tls", json!(null)),
        ("starttls", json!(null)),
    ] {
        let n = parse(json!({ "channel": { "type": "email",
            "server": { "host": "127.0.0.1", "port": 1, "security": security,
                "user": "me", "password": "${secret:PW}", "timeout": "2s" },
            "from": "smeltd@example.com", "to": ["${secret:TO}"],
            "subject": subject, "body": "Run ${run.id}" } }));
        let e = deliver(&n, "mail", &facts, &sec)
            .await
            .expect_err("no server");
        assert!(!e.contains("pa55word"), "{e}");
    }
    let n = parse(json!({ "channel": { "type": "email",
        "server": { "host": "${secret:NOPE}" },
        "from": "a@example.com", "to": ["b@example.com"] } }));
    let e = deliver(&n, "mail", &facts, &sec).await.expect_err("secret");
    assert!(e.contains("NOPE"), "{e}");
    for (k, v) in [("subject", "${secret:NOPE}"), ("body", "${secret:NOPE}")] {
        let mut ch = json!({ "type": "email", "server": { "host": "h" },
            "from": "a@example.com", "to": ["b@example.com"] });
        ch[k] = json!(v);
        assert!(
            deliver(&parse(json!({ "channel": ch })), "m", &facts, &sec)
                .await
                .is_err()
        );
    }
}
