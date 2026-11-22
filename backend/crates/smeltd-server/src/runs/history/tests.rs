//! Tests of the on-disk run history: files, cut-off runs, log cap and
//! retention.

use std::collections::BTreeMap;

use serde_json::{Value, json};
use uuid::Uuid;

use super::{CUT_OFF, History, LOG_LINES, Retention, age_days, checked, expired_at};
use crate::test_util::temp_dir;

/// A UUID v7 id made `ms` milliseconds after the epoch.
fn id_at(ms: u64) -> String {
    let ts = uuid::Timestamp::from_unix(uuid::NoContext, ms / 1000, (ms % 1000) as u32 * 1_000_000);
    Uuid::new_v7(ts).to_string()
}

/// A stored run body with status `status`.
fn run(id: &str, status: &str) -> Value {
    json!({
        "run_id": id, "name": "p", "kind": "pipeline", "status": status,
        "started_at": "2026-11-22T00:00:00.000Z", "steps": [], "path": "a.pipeline.yaml",
    })
}

/// Start then finish store the definition, the detail and the logs.
#[test]
fn stores_a_run() {
    let h = History::new(&temp_dir("hist-store"));
    let id = id_at(1_000);
    let mut logs = h
        .start(&id, "kind: Pipeline\n", &run(&id, "running"))
        .expect("start");
    logs.write(r#"{"level":"INFO","message":"hi"}"#);
    logs.close();
    assert_eq!(h.detail(&id).expect("detail")["status"], "running");
    h.finish(&id, &run(&id, "succeeded")).expect("finish");
    assert_eq!(h.detail(&id).expect("detail")["status"], "succeeded");
    assert_eq!(h.definition(&id).as_deref(), Some("kind: Pipeline\n"));
    let lines = h.logs(&id).expect("logs");
    assert_eq!(lines, vec![json!({"level": "INFO", "message": "hi"})]);
    let all = h.load().expect("load");
    assert_eq!(all[&id].status, "succeeded");
    assert_eq!(all[&id].name, "p");
}

/// Ids that aren't UUIDs read nothing, so `../x` can't leave the folder.
#[test]
fn foreign_ids_read_nothing() {
    let h = History::new(&temp_dir("hist-ids"));
    for id in ["../x", "", "nope", "00000000-0000-0000-0000-000000000000"] {
        assert!(h.detail(id).is_none(), "{id}");
        assert!(h.definition(id).is_none(), "{id}");
        assert!(h.logs(id).is_none(), "{id}");
        h.remove(id);
    }
    assert_eq!(checked("../x"), None);
    let upper = id_at(5).to_uppercase();
    assert_eq!(checked(&upper), Some(upper.to_lowercase()));
}

/// No folder yet lists nothing; stray and broken entries are skipped.
#[test]
fn load_skips_what_isnt_a_run() {
    let dir = temp_dir("hist-load");
    let h = History::new(&dir);
    assert!(h.load().expect("empty").is_empty());
    let good = id_at(2_000);
    h.start(&good, "", &run(&good, "succeeded"))
        .expect("start")
        .close();
    let base = dir.join(super::DIR);
    std::fs::create_dir_all(base.join("notes")).expect("dir");
    let broken = id_at(3_000);
    std::fs::create_dir_all(base.join(&broken)).expect("dir");
    std::fs::write(base.join(&broken).join("run.json"), "{").expect("write");
    std::fs::create_dir_all(base.join(good.to_uppercase())).expect("dir");
    let all = h.load().expect("load");
    assert_eq!(all.keys().cloned().collect::<Vec<_>>(), vec![good]);
}

/// A run a stopped server left running loads as `error` and is rewritten.
#[test]
fn cut_off_runs_become_errors() {
    let h = History::new(&temp_dir("hist-cut"));
    let (a, b, c) = (id_at(1), id_at(2), id_at(3));
    h.start(&c, "", &run(&c, "queued")).expect("start").close();
    h.start(&a, "", &run(&a, "running")).expect("start").close();
    h.start(&b, "", &run(&b, "cancelling"))
        .expect("start")
        .close();
    let all = h.load().expect("load");
    for id in [&a, &b, &c] {
        assert_eq!(all[id].status, "error");
        let d = h.detail(id).expect("detail");
        assert_eq!(d["status"], "error");
        assert_eq!(d["error"], CUT_OFF);
        assert_eq!(d["path"], "a.pipeline.yaml", "the rest is kept");
    }
}

/// Past [`LOG_LINES`] lines are only counted, and a last line says so.
#[test]
fn caps_the_log() {
    let h = History::new(&temp_dir("hist-cap"));
    let id = id_at(9);
    let mut logs = h.start(&id, "", &run(&id, "running")).expect("start");
    for _ in 0..LOG_LINES + 3 {
        logs.write("{}");
    }
    logs.close();
    let lines = h.logs(&id).expect("logs");
    assert_eq!(lines.len() as u64, LOG_LINES + 1);
    let last = &lines[lines.len() - 1];
    assert_eq!(last["message"], "3 more log lines were not stored.");
}

/// A torn last line (crash mid-write) is skipped, the rest still reads.
#[test]
fn skips_torn_log_lines() {
    let dir = temp_dir("hist-torn");
    let h = History::new(&dir);
    let id = id_at(7);
    h.start(&id, "", &run(&id, "succeeded"))
        .expect("start")
        .close();
    let file = dir.join(super::DIR).join(&id).join("logs.jsonl");
    std::fs::write(&file, "{\"message\":\"a\"}\n{\"mess").expect("write");
    assert_eq!(h.logs(&id).expect("logs"), vec![json!({"message": "a"})]);
}

/// Removing deletes the folder; removing twice is fine.
#[test]
fn removes_a_run() {
    let h = History::new(&temp_dir("hist-rm"));
    let id = id_at(4);
    h.start(&id, "", &run(&id, "succeeded"))
        .expect("start")
        .close();
    h.remove(&id);
    h.remove(&id);
    assert!(h.detail(&id).is_none());
    assert!(h.load().expect("load").is_empty());
}

/// Retention drops the oldest beyond `keep` and those too old; 0 days keeps
/// any age.
#[test]
fn picks_expired_runs() {
    const DAY: u64 = 86_400_000;
    let now = 100 * DAY;
    let ids: BTreeMap<String, ()> = [1, 50, 90, 99]
        .into_iter()
        .map(|d| (id_at(d * DAY), ()))
        .collect();
    let keys: Vec<&String> = ids.keys().collect();
    let pick = |keep, max_age_days| {
        let r = Retention { keep, max_age_days };
        expired_at(ids.keys(), r, now)
    };
    assert!(pick(10, 0).is_empty());
    assert_eq!(pick(2, 0), vec![keys[0].clone(), keys[1].clone()]);
    assert_eq!(pick(10, 30), vec![keys[0].clone(), keys[1].clone()]);
    assert_eq!(
        pick(10, 10),
        vec![keys[0].clone(), keys[1].clone(), keys[2].clone()]
    );
    assert_eq!(pick(0, 0).len(), 4);
    assert_eq!(
        Retention::default(),
        Retention {
            keep: 1000,
            max_age_days: 30
        }
    );
}

/// Age comes from the v7 timestamp; ids without one have no age.
#[test]
fn ages_from_the_id() {
    let id = id_at(86_400_000);
    assert_eq!(age_days(&id, 3 * 86_400_000), Some(2));
    assert_eq!(age_days(&id, 0), Some(0));
    assert_eq!(age_days(&Uuid::new_v4().to_string(), 1), None);
    assert_eq!(age_days("x", 1), None);
}
