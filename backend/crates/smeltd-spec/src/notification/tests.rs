//! Tests of notification files.

use serde_json::json;

use super::*;

/// A webhook notification with defaults only.
fn hook(url: &str) -> Notification {
    Notification {
        on: vec![Event::Failed],
        paths: Vec::new(),
        schedules: Vec::new(),
        enabled: true,
        channel: Channel::Webhook(Webhook {
            url: url.into(),
            format: WebhookFormat::Json,
            headers: BTreeMap::new(),
            body: None,
            timeout: None,
        }),
    }
}

/// An email notification with a login.
fn mail() -> Notification {
    Notification {
        channel: Channel::Email(Email {
            server: SmtpSettings {
                host: "smtp.example.com".into(),
                port: Some(2525),
                security: SmtpSecurity::None,
                user: Some("ops".into()),
                password: Some("${secret:SMTP_PASSWORD}".into()),
                timeout: Some(Span(std::time::Duration::from_secs(5))),
            },
            from: "smeltd <ops@example.com>".into(),
            to: vec!["team@example.com".into()],
            subject: Some("${run.name} ${run.status}".into()),
            body: Some("see ${run.id}".into()),
        }),
        ..hook("https://x")
    }
}

/// Short files read with defaults; full ones with every key.
#[test]
fn reads_files() {
    let n =
        parse_notification_file("channel: { type: webhook, url: 'https://h/x' }\n").expect("short");
    assert_eq!(n, hook("https://h/x"));
    let n = parse_notification_file(
        "on: [succeeded, cancelled]\npaths: [a/n.workflow.yaml]\nschedules: [nightly]\nenabled: false\nchannel:\n  type: webhook\n  url: ${secret:HOOK}\n  format: teams\n  headers: { X-Token: '${secret:T}' }\n  body: { text: '${run.message}' }\n  timeout: 3s\n",
    )
    .expect("full");
    assert_eq!(n.on, [Event::Succeeded, Event::Cancelled]);
    assert_eq!(n.paths, ["a/n.workflow.yaml"]);
    assert!(!n.enabled);
    let Channel::Webhook(w) = &n.channel else {
        panic!("webhook")
    };
    assert_eq!(w.format, WebhookFormat::Teams);
    assert_eq!(w.headers["X-Token"], "${secret:T}");
    assert_eq!(w.body, Some(json!({ "text": "${run.message}" })));
    assert_eq!(w.timeout.map(|t| t.0.as_secs()), Some(3));
}

/// Writing leaves defaults out, and any notification reads back the same.
#[test]
fn round_trips() {
    let v = serde_json::to_value(hook("https://h")).expect("json");
    assert_eq!(
        v,
        json!({ "channel": { "type": "webhook", "url": "https://h" } })
    );
    let mut variants = vec![hook("https://h"), mail()];
    for format in [
        WebhookFormat::Slack,
        WebhookFormat::Teams,
        WebhookFormat::Text,
    ] {
        let mut n = hook("${secret:H}");
        n.on = vec![Event::Succeeded, Event::Failed, Event::Cancelled];
        n.schedules = vec!["a".into()];
        if let Channel::Webhook(w) = &mut n.channel {
            w.format = format;
            w.headers.insert("A-B".into(), "c: d".into());
            w.body = Some(json!([1, "x", { "y": null }]));
        }
        variants.push(n);
    }
    for security in [SmtpSecurity::Starttls, SmtpSecurity::Tls] {
        let mut n = mail();
        n.enabled = false;
        if let Channel::Email(e) = &mut n.channel {
            e.server.security = security;
            e.server.user = None;
            e.server.password = None;
            e.subject = None;
        }
        variants.push(n);
    }
    for n in variants {
        let text = serde_json::to_string(&n).expect("json");
        assert_eq!(parse_notification_file(&text).expect(&text), n);
    }
}

/// Events, paths and schedules decide which runs a notification is for.
#[test]
fn picks_runs() {
    let mut n = hook("https://h");
    assert!(n.wants(Event::Failed, None, None));
    assert!(!n.wants(Event::Succeeded, None, None));
    n.paths = vec!["a.pipeline.yaml".into()];
    assert!(n.wants(Event::Failed, Some("a.pipeline.yaml"), None));
    assert!(!n.wants(Event::Failed, Some("b.pipeline.yaml"), None));
    assert!(!n.wants(Event::Failed, None, None));
    n.schedules = vec!["s".into()];
    assert!(n.wants(Event::Failed, Some("a.pipeline.yaml"), Some("s")));
    assert!(!n.wants(Event::Failed, Some("a.pipeline.yaml"), None));
    n.enabled = false;
    assert!(!n.wants(Event::Failed, Some("a.pipeline.yaml"), Some("s")));
    assert_eq!(Event::of_status("succeeded"), Some(Event::Succeeded));
    assert_eq!(Event::of_status("error"), Some(Event::Failed));
    assert_eq!(Event::of_status("failed"), Some(Event::Failed));
    assert_eq!(Event::of_status("cancelled"), Some(Event::Cancelled));
    assert_eq!(Event::of_status("running"), None);
}

/// Broken webhook rules are all reported, each at its line.
#[test]
fn reports_webhook_rules() {
    let ds = parse_notification_file(
        "on: []\npaths: [x.yaml]\nschedules: [-s]\nchannel:\n  type: webhook\n  url: ftp://h\n  headers: { 'a b': '${X}' }\n  body: { t: '${oops' }\n  timeout: 0\n",
    )
    .expect_err("bad");
    let lines: Vec<_> = ds.iter().map(|d| d.location.line).collect();
    assert_eq!(
        lines,
        [
            Some(1),
            Some(2),
            Some(3),
            Some(6),
            Some(7),
            Some(7),
            Some(8),
            Some(9)
        ]
    );
    assert!(ds.iter().all(|d| d.is_error()));
    let ds = check_notification(&hook(" "));
    assert!(ds.first_error().expect("e").summary.contains("\"url\""));
    assert!(check_notification(&hook("${secret:H}")).is_empty());
    assert!(check_notification(&hook("http://h/${run.name}")).is_empty());
    let ds = check_notification(&hook("${secret:}"));
    assert!(
        ds.first_error()
            .expect("e")
            .summary
            .contains("isn't a valid reference")
    );
}

/// Broken email rules are all reported; a password must be a secret.
#[test]
fn reports_email_rules() {
    let mut n = mail();
    assert!(check_notification(&n).is_empty());
    if let Channel::Email(e) = &mut n.channel {
        e.server.host = " ".into();
        e.server.port = Some(0);
        e.server.password = Some("hunter2".into());
        e.server.timeout = Some(Span(std::time::Duration::ZERO));
        e.from = String::new();
        e.to = vec![" ".into()];
        e.subject = Some("${nope}".into());
    }
    let ds = check_notification(&n);
    let at: Vec<String> = ds
        .iter()
        .map(|d| d.location.path.as_ref().expect("path").to_string())
        .collect();
    assert_eq!(
        at,
        [
            "channel.server.host",
            "channel.server.port",
            "channel.server.password",
            "channel.server.timeout",
            "channel.from",
            "channel.to",
            "channel.subject",
        ]
    );
    // Messages never echo the plain password.
    assert!(ds.iter().all(|d| !d.summary.contains("hunter2")));
    if let Channel::Email(e) = &mut n.channel {
        e.server.user = None;
    }
    let ds = check_notification(&n);
    assert!(ds.iter().any(|d| d.summary.contains("needs a \"user\"")));
    assert!(is_secret_ref("${secret:A}"));
    assert!(!is_secret_ref("x${secret:A}"));
    assert!(!is_secret_ref("${A}"));
}

/// Shape problems and empty files are refused.
#[test]
fn refuses_bad_shapes() {
    let ds = parse_notification_file("channel: { type: webhook, url: 'https://h' }\nwhen: now\n")
        .expect_err("unknown key");
    assert_eq!(ds.first_error().expect("e").location.line, Some(2));
    let ds = parse_notification_file("on: [maybe]\nchannel: { type: webhook, url: 'https://h' }\n")
        .expect_err("bad event");
    assert_eq!(ds.first_error().expect("e").location.line, Some(1));
    assert!(parse_notification_file("channel: { type: pigeon }\n").is_err());
    let ds = parse_notification_file("").expect_err("empty");
    assert!(ds.first_error().expect("e").summary.contains("\"channel\""));
}
