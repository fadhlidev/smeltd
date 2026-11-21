//! Tests of the `mail` task: build checks, and mails sent to a Mailpit
//! test server (one reusable container) and read back through its API.

use std::sync::OnceLock;

use serde_json::{Value, json};
use testcontainers::core::{IntoContainerPort as _, WaitFor};
use testcontainers::runners::SyncRunner as _;
use testcontainers::{GenericImage, ImageExt as _, ReuseDirective};

use super::*;
use crate::RunStatus;
use crate::nodes::testservers::{external, wait_listening};
use crate::tasks::testing::{error, problem, project, run};

/// A `mail` config sending to `to` through `server`.
fn config(server: Value) -> Value {
    json!({"server": server, "from": "a@example.com", "to": ["b@example.com"], "subject": "s"})
}

/// Missing recipients, bad addresses, half a login, blank host, port 0,
/// timeouts out of range and blank attachments are refused at their key;
/// the password never shows in the config's `Debug`.
#[test]
fn build_errors() {
    let local = json!({"host": "localhost", "security": "none"});
    let with = |k: &str, v: Value| {
        let mut c = config(local.clone());
        c[k] = v;
        c
    };
    let server = |k: &str, v: Value| {
        let mut s = local.clone();
        s[k] = v;
        config(s)
    };
    let cases = [
        (with("to", json!([])), "at least one recipient", "to"),
        (
            with("from", json!("nobody")),
            "isn't a mail address",
            "from",
        ),
        (
            with("cc", json!(["ok@x.org", "bad"])),
            "isn't a mail address",
            "cc[1]",
        ),
        (
            with("reply_to", json!("@")),
            "isn't a mail address",
            "reply_to",
        ),
        (
            with("attachments", json!([" "])),
            "needs a file name",
            "attachments",
        ),
        (server("host", json!(" ")), "can't be empty", "server.host"),
        (server("port", json!(0)), "can't be 0", "server.port"),
        (
            server("timeout", json!(0)),
            "Wait for the server",
            "server.timeout",
        ),
        (
            server("user", json!("u")),
            "Give the \"password\"",
            "server.password",
        ),
        (
            server("password", json!("p")),
            "Give the \"user\"",
            "server.user",
        ),
    ];
    for (c, msg, key) in cases {
        let (got, at) = error::<Mail>(c);
        assert!(got.contains(msg), "{got}");
        assert_eq!(at, key);
    }
    for security in ["starttls", "tls"] {
        let c = config(json!({"host": "smtp.example.com", "security": security, "timeout": 5}));
        let c: MailConfig = serde_json::from_value(c).expect("shape");
        assert!(Mail::build(c).is_ok(), "{security}");
    }
    let c = config(json!({"host": "h", "user": "u", "password": "pw-hidden-42"}));
    let c: MailConfig = serde_json::from_value(c).expect("shape");
    assert!(!format!("{c:?}").contains("pw-hidden-42"));
    assert!(format!("{c:?}").contains("***"));
}

/// The Mailpit test server: SMTP and API ports on the host. Any login is
/// accepted, without TLS. `SMELTD_TEST_MAILPIT_SMTP` and
/// `SMELTD_TEST_MAILPIT_API` (`host:port`, both set) point at a running one
/// instead.
fn mailpit() -> &'static (String, u16, u16) {
    static S: OnceLock<(String, u16, u16)> = OnceLock::new();
    S.get_or_init(|| {
        if let (Some((host, smtp)), Some((_, api))) =
            (external("MAILPIT_SMTP"), external("MAILPIT_API"))
        {
            wait_listening(&host, smtp);
            wait_listening(&host, api);
            return (host, smtp, api);
        }
        std::thread::spawn(|| {
            let c = GenericImage::new("docker.io/axllent/mailpit", "v1.29")
                .with_exposed_port(1025.tcp())
                .with_exposed_port(8025.tcp())
                .with_wait_for(WaitFor::message_on_stdout("accessible via"))
                .with_env_var("MP_SMTP_AUTH_ACCEPT_ANY", "1")
                .with_env_var("MP_SMTP_AUTH_ALLOW_INSECURE", "1")
                .with_container_name("smeltd-test-mailpit")
                .with_reuse(ReuseDirective::Always)
                .start()
                .expect("start the test container (is DOCKER_HOST set?)");
            let host = c.get_host().expect("host").to_string();
            let smtp = c.get_host_port_ipv4(1025).expect("smtp port");
            let api = c.get_host_port_ipv4(8025).expect("api port");
            // Reused: leave it running for the next test run.
            std::mem::forget(c);
            // A stopped reused container is started again without waiting
            // for its log line.
            wait_listening(&host, smtp);
            wait_listening(&host, api);
            (host, smtp, api)
        })
        .join()
        .expect("container start-up thread")
    })
}

/// The one message Mailpit holds with subject `subject`, in full.
fn received(subject: &str) -> Value {
    let (host, _, api) = mailpit();
    let get = |path: &str| -> Value {
        let text = ureq::get(&format!("http://{host}:{api}{path}"))
            .call()
            .expect("mailpit API")
            .body_mut()
            .read_to_string()
            .expect("body");
        serde_json::from_str(&text).expect("json")
    };
    let found = get(&format!("/api/v1/search?query=subject:%22{subject}%22"));
    let list = found["messages"].as_array().expect("messages");
    assert_eq!(list.len(), 1, "{found}");
    get(&format!(
        "/api/v1/message/{}",
        list[0]["ID"].as_str().expect("id")
    ))
}

/// Addresses of header list `key` of message `m`.
fn addresses(m: &Value, key: &str) -> Vec<String> {
    m[key]
        .as_array()
        .expect("list")
        .iter()
        .map(|a| a["Address"].as_str().expect("address").to_owned())
        .collect()
}

/// A mail with login, every recipient kind, an HTML body and two
/// attachments (one listed, one the previous task found) arrives whole;
/// a missing attachment and an unreachable server fail without showing
/// the password.
#[tokio::test]
async fn sends_through_smtp() {
    let (host, smtp, _) = mailpit();
    let dir = project("mail", &[]);
    std::fs::write(dir.join("report.csv"), "a,b\n1,2\n").expect("write");
    std::fs::write(dir.join("found.txt"), "found").expect("write");
    let tag = format!("smeltd-{}-{}", std::process::id(), line!());
    let server = format!(
        "server: {{ host: '{host}', port: {smtp}, security: none, user: u, password: '${{secret:PW}}' }}"
    );
    let mail = format!(
        "{{ id: t, type: mail, {server}, from: 'Smeltd <etl@example.com>', \
         to: [ops@example.com], cc: [lead@example.com], bcc: [audit@example.com], \
         reply_to: help@example.com, subject: '{tag}', body: '<b>done</b>', html: true, \
         attachments: [report.csv], attach_previous_files: true }}"
    );
    let def = format!(
        "{{ id: f, type: file_exists, file: found.txt }}, {mail}]\n\
         edges: [{{ from: s, to: f }}, {{ from: f, to: t }}]"
    );
    let r = run_def(&dir, &def).await;
    assert_eq!(r.status, RunStatus::Succeeded, "{:?}", r.steps);
    let m = received(&tag);
    assert_eq!(m["From"]["Address"], "etl@example.com");
    assert_eq!(addresses(&m, "To"), ["ops@example.com"]);
    assert_eq!(addresses(&m, "Cc"), ["lead@example.com"]);
    assert_eq!(addresses(&m, "Bcc"), ["audit@example.com"]);
    assert_eq!(addresses(&m, "ReplyTo"), ["help@example.com"]);
    assert!(m["HTML"].as_str().expect("html").contains("<b>done</b>"));
    let names: Vec<&str> = m["Attachments"]
        .as_array()
        .expect("attachments")
        .iter()
        .map(|a| a["FileName"].as_str().expect("name"))
        .collect();
    assert_eq!(names, ["report.csv", "found.txt"]);

    let plain = format!(
        "{{ id: t, type: mail, {server}, from: etl@example.com, to: [ops@example.com], \
         subject: '{tag}-plain', body: hello, attachments: [gone.csv] }}"
    );
    let r = run(&dir, &plain).await;
    assert!(problem(&r).contains("gone.csv"), "{}", problem(&r));
    let down = "{ id: t, type: mail, server: { host: 127.0.0.1, port: 1, security: none, user: u, \
                password: '${secret:PW}', timeout: 2 }, from: etl@example.com, to: [o@example.com], \
                subject: x }";
    let r = run(&dir, down).await;
    assert!(
        problem(&r).contains("Could not reach the mail server"),
        "{}",
        problem(&r)
    );
    assert!(!format!("{r:?}").contains("pw-hidden-42"));
    let plain = plain.replace(", attachments: [gone.csv]", "");
    let r = run(&dir, &plain).await;
    assert_eq!(r.status, RunStatus::Succeeded, "{:?}", r.steps[1].error);
    assert_eq!(
        received(&format!("{tag}-plain"))["Text"]
            .as_str()
            .map(str::trim),
        Some("hello")
    );
    std::fs::remove_dir_all(&dir).expect("clean");
}

/// A server that wants `STARTTLS` but doesn't offer it refuses the mail
/// before any login is sent.
#[tokio::test]
async fn starttls_is_required() {
    let (host, smtp, _) = mailpit();
    let dir = project("mail-tls", &[]);
    let mail = format!(
        "{{ id: t, type: mail, server: {{ host: '{host}', port: {smtp}, timeout: 5 }}, \
         from: etl@example.com, to: [o@example.com], subject: x }}"
    );
    let r = run(&dir, &mail).await;
    assert_eq!(r.status, RunStatus::Failed);
    std::fs::remove_dir_all(&dir).expect("clean");
}

/// Runs a workflow whose tasks are `start` (`s`) and `rest`: more tasks,
/// `]`, then the `edges:` line.
async fn run_def(dir: &std::path::Path, rest: &str) -> crate::RunReport {
    let def = smeltd_spec::Definition::parse(&format!(
        "apiVersion: smeltd/v1\nkind: Workflow\nname: w\ntasks: [{{ id: s, type: start }}, {rest}\n"
    ))
    .expect("workflow parses");
    let ctx = crate::tasks::testing::context(dir);
    crate::run_with(
        &crate::Registry::builtin(),
        &def,
        &ctx,
        &tokio_util::sync::CancellationToken::new(),
    )
    .await
    .expect("run")
}
