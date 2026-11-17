//! Tests of `json_input` over files, plus the config checks.

use std::path::PathBuf;

use arrow_array::RecordBatch;
use serde_json::json;
use smeltd_core::Diagnostic;

use super::*;
use crate::nodes::file_read::tests::{col, temp_dir, text};
use crate::nodes::testing::{collect, config};
use crate::pipeline::BATCH_ROWS;

/// Writes `body` to `<temp>/<dir>/<name>` and returns its path.
fn file(dir: &str, name: &str, body: &str) -> PathBuf {
    let path = temp_dir(&format!("json-{dir}")).join(name);
    std::fs::write(&path, body).expect("write");
    path
}

/// Builds from JSON.
fn build(v: serde_json::Value) -> Result<Box<dyn Node>, Diagnostic> {
    JsonInput::build(config(v))
}

/// Runs a node built from `v` as a source.
async fn run(v: serde_json::Value) -> Result<Vec<RecordBatch>, Diagnostic> {
    collect(build(v).expect("build"), Vec::new()).await
}

/// Build error of `v`.
fn fails(v: serde_json::Value) -> Diagnostic {
    match build(v) {
        Ok(_) => panic!("should not build"),
        Err(d) => d,
    }
}

/// Values found by many-value paths make records, single values repeat,
/// missing ones are null, and everything is typed.
#[tokio::test]
async fn reads_records_from_a_file() {
    let p = file(
        "basic",
        "a.json",
        r#"{ "shop": { "name": "North" }, "orders": [
            { "id": 1, "total": 9.5, "day": "02/01/2024" },
            { "id": 2, "total": null, "day": "03/01/2024", "note": "x" } ] }"#,
    );
    let out = run(json!({ "file": text(&p), "fields": [
        { "name": "id", "path": "$.orders[*].id", "type": "integer" },
        { "name": "total", "path": "$.orders[*].total", "type": "number" },
        { "name": "day", "path": "$.orders[*].day", "type": "date", "format": { "mask": "%d/%m/%Y" } },
        { "name": "shop", "path": "$.shop.name" },
        { "name": "none", "path": "$.nothing" }
    ] }))
    .await
    .expect("runs");
    assert_eq!(out.len(), 1);
    let b = &out[0];
    assert_eq!(
        b.schema().field(0).data_type(),
        &arrow_schema::DataType::Int64
    );
    assert_eq!(col(b, 0), ["1", "2"]);
    assert_eq!(col(b, 1), ["9.5", "null"]);
    assert_eq!(col(b, 2), ["2024-01-02", "2024-01-03"]);
    assert_eq!(col(b, 3), ["North", "North"]);
    assert_eq!(col(b, 4), ["null", "null"]);
}

/// A pattern reads files in name order and the file name field says
/// where each record came from; big documents are sent in full batches.
#[tokio::test]
async fn reads_patterns_in_batches() {
    let dir = temp_dir("json-pattern");
    let many: Vec<usize> = (0..BATCH_ROWS + 3).collect();
    std::fs::write(dir.join("b.json"), json!({ "v": many }).to_string()).expect("write");
    std::fs::write(dir.join("a.json"), r#"{ "v": [7] }"#).expect("write");
    std::fs::write(dir.join("skip.txt"), "not json").expect("write");
    let out = run(json!({
        "file": text(&dir.join("*.json")),
        "file_name_field": "src",
        "fields": [{ "name": "v", "path": "$.v[*]", "type": "integer" }]
    }))
    .await
    .expect("runs");
    let rows: Vec<usize> = out.iter().map(RecordBatch::num_rows).collect();
    assert_eq!(rows, [1, BATCH_ROWS, 3]);
    assert_eq!(col(&out[0], 0), ["7"]);
    assert!(col(&out[0], 1)[0].ends_with("a.json"));
    assert!(col(&out[1], 1)[0].ends_with("b.json"));
}

/// A document finding nothing sends nothing.
#[tokio::test]
async fn empty_results() {
    let p = file("empty", "a.json", r#"{ "v": [] }"#);
    let out = run(json!({ "file": text(&p), "fields": [{ "name": "v", "path": "$.v[*]" }] }))
        .await
        .expect("runs");
    assert!(out.is_empty());
}

/// Broken JSON, paths not lining up, a missing file and bad values with
/// no error link fail the node.
#[tokio::test]
async fn run_failures() {
    let bad = file("bad", "a.json", "{ \"v\": [1, }");
    let d = run(json!({ "file": text(&bad), "fields": [{ "name": "v", "path": "$.v" }] }))
        .await
        .expect_err("bad json");
    assert!(d.summary.ends_with("a.json\" isn't valid JSON."), "{d:?}");
    let uneven = file("uneven", "a.json", r#"{ "a": [1, 2], "b": [1, 2, 3] }"#);
    let d = run(json!({ "file": text(&uneven), "fields": [
        { "name": "a", "path": "$.a[*]" }, { "name": "b", "path": "$.b[*]" }
    ] }))
    .await
    .expect_err("uneven");
    assert!(d.summary.contains("don't line up"), "{d:?}");
    assert!(
        d.detail.as_deref().is_some_and(|t| t.contains("a.json")),
        "{d:?}"
    );
    let d = run(
        json!({ "file": text(&uneven.with_file_name("gone.json")), "fields": [
        { "name": "a", "path": "$.a" }
    ] }),
    )
    .await
    .expect_err("missing");
    assert!(d.summary.contains("gone.json"), "{d:?}");
    let typed = file("typed", "a.json", r#"{ "a": ["x"] }"#);
    let d = run(json!({ "file": text(&typed), "fields": [
        { "name": "a", "path": "$.a[*]", "type": "integer" }
    ] }))
    .await
    .expect_err("bad value");
    assert!(d.summary.contains("record 1 of"), "{d:?}");
}

/// Config problems point at the key at fault.
#[test]
fn config_checks() {
    let field = json!([{ "name": "a", "path": "$.a" }]);
    let cases = [
        (json!({ "fields": field }), None, "Set \"file\""),
        (
            json!({ "file": "x", "source_field": "d", "fields": field }),
            Some("source_field"),
            "not both",
        ),
        (
            json!({ "file": " ", "fields": field }),
            Some("file"),
            "needs a file name",
        ),
        (
            json!({ "source_field": " ", "fields": field }),
            Some("source_field"),
            "needs a field name",
        ),
        (
            json!({ "source_field": "d", "file_name_field": "f", "fields": field }),
            Some("file_name_field"),
            "only applies",
        ),
        (
            json!({ "file": "x", "file_name_field": "a", "fields": field }),
            Some("file_name_field"),
            "already one",
        ),
        (
            json!({ "file": "x", "file_name_field": "", "fields": field }),
            Some("file_name_field"),
            "needs a field",
        ),
        (
            json!({ "file": "x", "fields": [] }),
            Some("fields"),
            "at least one",
        ),
        (
            json!({ "file": "x", "fields": [{ "name": "a", "path": "a.b" }] }),
            Some("fields[0].path"),
            "isn't a valid JSONPath",
        ),
        (
            json!({ "file": "x", "fields": [{ "name": "a", "path": "$.a", "type": "date", "format": { "mask": "%Q" } }] }),
            Some("fields[0].format.mask"),
            "",
        ),
    ];
    for (v, at, text) in cases {
        let d = fails(v.clone());
        assert!(d.summary.contains(text), "{v}: {d:?}");
        assert_eq!(
            d.location.path.as_ref().map(|p| p.to_string()).as_deref(),
            at,
            "{v}: {d:?}"
        );
    }
}
