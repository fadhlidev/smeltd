//! Tests of [`Span`], [`Retry`] and the task keys they back.

use std::time::Duration;

use super::*;
use crate::Task;
use crate::fixtures::yaml;

/// `{ v: <yaml> }` read as a span.
fn span(v: &str) -> Result<Span, String> {
    /// Wrapper so a bare scalar can be read.
    #[derive(Deserialize)]
    struct W {
        /// The value.
        v: Span,
    }
    serde_saphyr::from_str::<W>(&format!("v: {v}"))
        .map(|w| w.v)
        .map_err(|e| e.to_string())
}

/// Text in `humantime` form and plain seconds both read; written back as text.
#[test]
fn reads_spans() {
    let s = |v| span(v).expect(v).0;
    assert_eq!(s("10s"), Duration::from_secs(10));
    assert_eq!(s("5m"), Duration::from_secs(300));
    assert_eq!(s("'1h 30m'"), Duration::from_secs(5400));
    assert_eq!(s("500ms"), Duration::from_millis(500));
    assert_eq!(s("600"), Duration::from_secs(600));
    assert_eq!(s("0.25"), Duration::from_millis(250));
    assert_eq!(s("' 2days '"), Duration::from_secs(172_800));
    assert_eq!(
        serde_json::to_value(Span(Duration::from_secs(5400))).expect("json"),
        "1h 30m"
    );
    assert_eq!(Span(Duration::from_millis(1500)).to_string(), "1s 500ms");
}

/// Negative numbers, text without a unit and unknown units are refused
/// with a message that says what was wrong.
#[test]
fn refuses_bad_spans() {
    for (v, want) in [
        ("-1", "can't be negative"),
        ("-0.5", "not a usable number"),
        ("10", ""),
        ("ten", "is not a length of time"),
        ("5 nights", "unknown time unit"),
        ("true", "length of time such as 10s"),
    ] {
        match span(v) {
            Ok(_) if want.is_empty() => {}
            Ok(s) => panic!("{v} read as {s:?}"),
            Err(e) => assert!(e.contains(want), "{v}: {e}"),
        }
    }
}

/// Only `attempts` is needed: the wait defaults to 10s, constant, no cap.
#[test]
fn retry_defaults() {
    let r: Retry = yaml("{ attempts: 3 }");
    assert_eq!(
        r,
        Retry {
            attempts: 3,
            delay: Span(Duration::from_secs(10)),
            backoff: Backoff::Constant,
            max_delay: None,
        }
    );
    let r: Retry = yaml("{ attempts: 4, delay: 1s, backoff: exponential, max_delay: 5m }");
    assert_eq!(r.backoff, Backoff::Exponential);
    assert_eq!(r.max_delay, Some(Span(Duration::from_secs(300))));
    let json = serde_json::to_value(&r).expect("json");
    assert_eq!(json["delay"], "1s");
    assert!(serde_saphyr::from_str::<Retry>("{ attempts: 2, wait: 1s }").is_err());
    assert!(serde_saphyr::from_str::<Retry>("{ attempts: 2, backoff: linear }").is_err());
    assert!(serde_saphyr::from_str::<Retry>("{ delay: 1s }").is_err());
}

/// `timeout` and `retry` are task keys, not task config, and are written
/// back only when set.
#[test]
fn task_keys() {
    let t: Task = yaml("{ id: a, type: x, timeout: 30m, retry: { attempts: 2 }, n: 1 }");
    assert_eq!(t.timeout, Some(Span(Duration::from_secs(1800))));
    assert_eq!(t.retry.as_ref().map(|r| r.attempts), Some(2));
    assert_eq!(t.config.len(), 1);
    let json = serde_json::to_value(&t).expect("json");
    assert_eq!(json["timeout"], "30m");
    assert_eq!(json["retry"]["attempts"], 2);

    let t: Task = yaml("{ id: a, type: x }");
    assert!(t.timeout.is_none() && t.retry.is_none());
    let json = serde_json::to_value(&t).expect("json");
    assert!(json.get("timeout").is_none() && json.get("retry").is_none());
}

/// Problems of a workflow `src` as `(summary, detail, path)`.
fn problems(src: &str) -> Vec<(String, String, String)> {
    raw(src)
        .diagnose()
        .into_iter()
        .map(|d| {
            (
                d.summary,
                d.detail.unwrap_or_default(),
                d.location.path.map(|p| p.to_string()).unwrap_or_default(),
            )
        })
        .collect()
}

/// `src` parsed without validating.
fn raw(src: &str) -> crate::Definition {
    crate::Definition::parse(src).expect("fixture parses")
}

/// A zero timeout, attempts out of range and a max_delay below delay
/// are errors at their key; max_delay on a constant wait only warns.
#[test]
fn checks_task_timing() {
    let wf = |task: &str| {
        format!(
            "apiVersion: smeltd/v1\nkind: Workflow\nname: w\ntasks:\n  - {{ id: s, type: start }}\n  - {{ id: t, type: x, {task} }}\nedges: [{{ from: s, to: t }}]\n"
        )
    };
    assert!(problems(&wf("timeout: 5m, retry: { attempts: 3 }")).is_empty());
    let got = problems(&wf("timeout: 0s"));
    assert_eq!(got.len(), 1, "{got:?}");
    assert!(got[0].0.contains("longer than 0") && got[0].2 == "tasks[1].timeout");
    for n in [0, 101] {
        let got = problems(&wf(&format!("retry: {{ attempts: {n} }}")));
        assert!(
            got[0].0.contains(&format!("1 to 100 times, not {n}")),
            "{got:?}"
        );
        assert_eq!(got[0].2, "tasks[1].retry.attempts");
    }
    let got = problems(&wf(
        "retry: { attempts: 2, delay: 1m, backoff: exponential, max_delay: 10s }",
    ));
    assert!(
        got[0]
            .0
            .contains("max_delay (10s) shorter than its delay (1m)"),
        "{got:?}"
    );
    let d = raw(&wf("retry: { attempts: 2, max_delay: 10s }")).diagnose();
    assert_eq!((d.error_count(), d.warning_count()), (0, 1));
    assert!(
        problems(&wf(
            "retry: { attempts: 2, delay: 1s, backoff: exponential, max_delay: 1s }"
        ))
        .is_empty()
    );
}

/// Text from the command line or the API reads like YAML values; seconds
/// may be text too.
#[test]
fn parses_text() {
    let s = |v: &str| v.parse::<Span>().map(|s| s.0);
    assert_eq!(s("90"), Ok(Duration::from_secs(90)));
    assert_eq!(s("0.5"), Ok(Duration::from_millis(500)));
    assert_eq!(s(" 1h 30m "), Ok(Duration::from_secs(5400)));
    assert!(
        s("-1")
            .expect_err("negative")
            .contains("not a usable number")
    );
    assert!(
        s("soon")
            .expect_err("junk")
            .contains("is not a length of time")
    );
    assert_eq!(span("'45'").map(|s| s.0), Ok(Duration::from_secs(45)));
}

/// The root `timeout` reads on both kinds and is written back; zero is
/// refused at its key; absent means no limit.
#[test]
fn run_timeout() {
    let wf = "apiVersion: smeltd/v1\nkind: Workflow\nname: w\ntimeout: 2h\ntasks: [{ id: s, type: start }]\n";
    let def = raw(wf);
    assert_eq!(def.timeout(), Some(Duration::from_secs(7200)));
    assert_eq!(serde_json::to_value(&def).expect("json")["timeout"], "2h");
    let p = "apiVersion: smeltd/v1\nkind: Pipeline\nname: p\nnodes: [{ id: g, type: g }]\n";
    assert_eq!(raw(p).timeout(), None);
    let zero = p.replace("name: p\n", "name: p\ntimeout: 0s\n");
    assert_eq!(raw(&zero).timeout(), Some(Duration::ZERO));
    let got = problems(&zero);
    assert!(
        got.iter()
            .any(|(s, _, at)| s == "The run needs a timeout longer than 0." && at == "timeout"),
        "{got:?}"
    );
    assert!(problems(wf).is_empty(), "{:?}", problems(wf));
}

/// The schema takes text or a number of seconds.
#[test]
fn span_schema() {
    let s = serde_json::to_value(schemars::schema_for!(Span)).expect("json");
    assert_eq!(s["anyOf"][0]["type"], "string");
    assert_eq!(s["anyOf"][1]["type"], "number");
}
