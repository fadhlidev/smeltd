//! What notifications say: run facts, filling and default bodies.

use std::collections::BTreeMap;

use serde_json::{Value, json};
use smeltd_engine::secrets::Secrets;
use smeltd_spec::notification::{Event, WebhookFormat};

use super::super::render::{Facts, Filler};
use crate::runs::{Asked, Detail, Summary};

/// Secrets with only `vars` (as if from `SMELTD_SECRET_*`).
pub(super) fn secrets(vars: &[(&str, &str)]) -> Secrets {
    let dir = crate::test_util::temp_dir("notification-secrets");
    let at = smeltd_engine::secrets::StoreLocation {
        file: dir.join("secrets.db"),
        key_file: dir.join("master.key"),
        key: None,
    };
    Secrets::for_run(
        vars.iter()
            .map(|(k, v)| (format!("SMELTD_SECRET_{k}"), (*v).to_owned())),
        &at,
    )
    .expect("secrets")
}

/// A run named `load` of `flows/load.pipeline.yaml` that ended `status`.
pub(super) fn detail(status: &str) -> Detail {
    Detail {
        summary: Summary {
            run_id: "r1".into(),
            name: "load".into(),
            kind: "pipeline".into(),
            status: status.into(),
            started_at: "2026-01-01T00:00:00.000Z".into(),
            queued_ms: None,
            finished_at: Some("2026-01-01T00:00:02.500Z".into()),
            duration_ms: Some(2500),
            path: Some("flows/load.pipeline.yaml".into()),
            schedule: Some("nightly".into()),
            worker: None,
        },
        asked: Asked::default(),
        steps: Vec::new(),
        error: (status == "failed").then(|| "no such table".into()),
        paused: None,
    }
}

/// A finished run gives every `${run.*}` and a one-line message; a run
/// still going gives nothing.
#[test]
fn facts_of_a_run() {
    let f = Facts::of(&detail("failed")).expect("ended");
    assert_eq!(f.event, Event::Failed);
    assert_eq!(f.path.as_deref(), Some("flows/load.pipeline.yaml"));
    assert_eq!(f.schedule.as_deref(), Some("nightly"));
    assert_eq!(f.vars["run.duration_ms"], "2500");
    assert_eq!(
        f.vars["run.message"],
        "pipeline \"load\" (flows/load.pipeline.yaml) started by schedule nightly failed \
         in 2.5s: no such table. Run r1."
    );
    let ok = Facts::of(&detail("succeeded")).expect("ended");
    assert_eq!(ok.vars["run.error"], "");
    assert!(!ok.vars["run.message"].contains(": "));
    assert_eq!(Facts::of(&detail("running")), None);
    for e in [Event::Succeeded, Event::Failed, Event::Cancelled] {
        let s = Facts::sample(e);
        assert_eq!(s.event, e);
        assert_eq!(Event::of_status(&s.vars["run.status"]), Some(e));
        assert_eq!(s.vars["run.error"].is_empty(), e != Event::Failed);
    }
}

/// References are filled, secret values are hidden in errors, a missing
/// secret or broken text is an error, and JSON bodies are filled deeply.
#[test]
fn fills_texts() {
    let facts = Facts::of(&detail("failed")).expect("ended");
    let s = secrets(&[("TOKEN", "s3cr3t"), ("EMPTY", "")]);
    let mut f = Filler::new(&facts, "ops", &s);
    assert_eq!(
        f.fill("${notification.name}: ${run.name} ${run.status} ${run.nope}")
            .expect("fill"),
        "ops: load failed "
    );
    assert_eq!(f.hide("x s3cr3t y"), "x s3cr3t y");
    assert_eq!(
        f.fill("Bearer ${secret:TOKEN}").expect("fill"),
        "Bearer s3cr3t"
    );
    assert_eq!(f.fill("${secret:EMPTY}").expect("fill"), "");
    assert_eq!(f.hide("x s3cr3t y"), "x *** y");
    let missing = f.fill("${secret:NOPE}").expect_err("missing");
    assert!(missing.contains("\"NOPE\" isn't set"), "{missing}");
    assert!(f.fill("${run.name").is_err());
    let body = json!({"to": ["${run.name}", 1], "n": {"t": "${run.status}"}, "b": true});
    assert_eq!(
        f.fill_value(&body).expect("fill"),
        json!({"to": ["load", 1], "n": {"t": "failed"}, "b": true})
    );
    assert!(f.fill_value(&json!(["${secret:NOPE}"])).is_err());
    assert!(f.fill_value(&json!({"a": "${secret:NOPE}"})).is_err());
}

/// Default subject, mail text and every webhook format.
#[test]
fn default_bodies() {
    let facts = Facts::of(&detail("failed")).expect("ended");
    let s = secrets(&[]);
    let f = Filler::new(&facts, "ops", &s);
    assert_eq!(f.subject(), "[smeltd] load failed");
    let body = f.body();
    assert!(body.starts_with(f.message()));
    assert!(body.contains("Started: 2026-01-01T00:00:00.000Z\n"));
    assert!(body.contains("Finished: 2026-01-01T00:00:02.500Z\n"));
    let sample = Facts::sample(Event::Succeeded);
    assert!(!Filler::new(&sample, "t", &s).body().contains("Started"));

    let parse = |fmt| {
        let (kind, text) = f.webhook_body(fmt);
        (kind, serde_json::from_str::<Value>(&text).ok(), text)
    };
    let (kind, _, text) = parse(WebhookFormat::Text);
    assert_eq!(
        (kind, text.as_str()),
        ("text/plain; charset=utf-8", f.message())
    );
    let (kind, v, _) = parse(WebhookFormat::Slack);
    assert_eq!(kind, "application/json");
    assert_eq!(v, Some(json!({"text": f.message()})));
    let (_, v, _) = parse(WebhookFormat::Teams);
    let v = v.expect("json");
    assert_eq!(v["type"], "message");
    assert_eq!(
        v["attachments"][0]["content"]["body"][0]["text"],
        f.message()
    );
    let (_, v, _) = parse(WebhookFormat::Json);
    let v = v.expect("json");
    assert_eq!(v["event"], "failed");
    assert_eq!(v["notification"], "ops");
    assert_eq!(v["run"]["id"], "r1");
    assert_eq!(v["run"]["path"], "flows/load.pipeline.yaml");
    let keys: BTreeMap<_, _> = v["run"]
        .as_object()
        .expect("run")
        .clone()
        .into_iter()
        .collect();
    assert_eq!(keys.len(), 11);
}
