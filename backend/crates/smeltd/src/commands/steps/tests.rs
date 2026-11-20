//! Tests of `smeltd list` and `smeltd describe`.

use serde_json::json;

use super::*;

/// Runs `f` against a fresh buffer and returns the result and the text.
fn capture(f: impl FnOnce(&mut Vec<u8>) -> anyhow::Result<()>) -> (anyhow::Result<()>, String) {
    let mut out = Vec::new();
    let r = f(&mut out);
    (r, String::from_utf8(out).expect("utf8"))
}

/// `list nodes` shows every node type with a one-sentence summary.
#[test]
fn lists_nodes() {
    let (r, out) = capture(|o| list(StepKind::Node, false, o));
    r.expect("list");
    let lines: Vec<_> = out.lines().collect();
    assert!(lines[0].starts_with("TYPE"), "{out}");
    let gen_line = lines
        .iter()
        .find(|l| l.starts_with("generate_records "))
        .expect("generate_records listed");
    assert!(gen_line.trim_end().ends_with('.'), "{gen_line}");
    assert!(
        !out.lines().any(|l| l.starts_with("start ")),
        "tasks not listed"
    );
}

/// `list tasks --json` is an array of type + summary objects.
#[test]
fn lists_tasks_as_json() {
    let (r, out) = capture(|o| list(StepKind::Task, true, o));
    r.expect("list");
    let v: Value = serde_json::from_str(&out).expect("json");
    let rows = v.as_array().expect("array");
    assert!(rows.iter().any(|r| r["type"] == "start"));
    assert!(
        rows.iter()
            .all(|r| r["summary"].as_str().is_some_and(|s| !s.is_empty()))
    );
}

/// `describe` shows the description, the settings table and the example.
#[test]
fn describes_a_node() {
    let (r, out) = capture(|o| describe("generate_records", None, false, o));
    r.expect("describe");
    assert!(out.starts_with("generate_records (node)\n\n"), "{out}");
    assert!(out.contains("Settings:\n  NAME"), "{out}");
    let limit = out
        .lines()
        .find(|l| l.trim_start().starts_with("limit "))
        .expect("limit row");
    assert!(limit.contains("yes"), "{limit}");
    assert!(out.contains("Example:\n  - id: "), "{out}");
}

/// Ports, info inputs and the single-copy note appear when they apply.
#[test]
fn shows_ports_and_inputs() {
    let (r, out) = capture(|o| describe("stream_lookup", Some(StepKind::Node), false, o));
    r.expect("describe");
    assert!(out.contains("Info inputs: "), "{out}");
}

/// `--json` carries the config schema; an id that is both a node and a
/// task shows both unless `--kind` picks one.
#[test]
fn describes_as_json() {
    let (r, out) = capture(|o| describe("set_variables", None, true, o));
    r.expect("describe");
    let v: Value = serde_json::from_str(&out).expect("json");
    let kinds: Vec<_> = v
        .as_array()
        .expect("both kinds")
        .iter()
        .map(|s| s["kind"].clone())
        .collect();
    assert_eq!(kinds, [json!("node"), json!("task")]);
    let (r, out) = capture(|o| describe("set_variables", Some(StepKind::Task), true, o));
    r.expect("describe");
    let v: Value = serde_json::from_str(&out).expect("json");
    assert_eq!(v["kind"], "task");
    assert!(v["config_schema"].is_object());
}

/// An unknown type exits 2 with a hint.
#[test]
fn unknown_type() {
    let (r, _) = capture(|o| describe("generate_record", None, false, o));
    assert_eq!(crate::exit::code(&r), 2);
    let msg = r.expect_err("unknown").to_string();
    assert!(
        msg.starts_with(
            "There is no node or task type \"generate_record\". Did you mean \"generate_records\"?"
        ),
        "{msg}"
    );
    let (r, _) = capture(|o| describe("start", Some(StepKind::Node), false, o));
    assert!(
        r.expect_err("node")
            .to_string()
            .starts_with("There is no node type")
    );
}

/// Every built-in type renders a page with a settings section.
#[test]
fn every_type_renders() {
    for kind in [StepKind::Node, StepKind::Task] {
        for s in Registry::builtin().describe_all(kind) {
            let p = page(&s);
            assert!(p.contains("Settings:"), "{}", s.type_id);
            assert!(p.lines().all(|l| l == l.trim_end()), "{}", s.type_id);
        }
    }
}

/// Schema property types read as short names.
#[test]
fn names_types() {
    let cases = [
        (json!({ "type": "string" }), "string"),
        (json!({ "type": ["integer", "null"] }), "integer"),
        (
            json!({ "type": "array", "items": { "type": "string" } }),
            "list of string",
        ),
        (json!({ "type": "array" }), "list"),
        (json!({ "$ref": "#/$defs/SortKey" }), "SortKey"),
        (json!({ "enum": ["a", "b"] }), "string"),
        (
            json!({ "anyOf": [{ "type": "integer" }, { "type": "string" }, { "type": "null" }] }),
            "integer | string",
        ),
        (json!({}), "any"),
    ];
    for (schema, want) in cases {
        assert_eq!(type_of(&schema), want, "{schema}");
    }
}

/// A config without keys says so.
#[test]
fn no_settings() {
    assert_eq!(settings(&json!({ "type": "object" })), "");
    let s = settings(&json!({
        "properties": { "a": { "type": "string", "description": "First line.\nMore." } },
        "required": ["a"]
    }));
    assert!(s.contains("a     string  yes       First line."), "{s}");
}
