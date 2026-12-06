//! Unit tests for `regex_evaluation`.

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{ArrayRef, RecordBatch, StringArray};
use serde_json::json;

use super::{RegexEvaluation, RegexEvaluationConfig};
use crate::nodes::testing::{collect, config};
use crate::pipeline::run_detached_rejecting;
use crate::registry::NodeSpec;

/// Config validation catches empty field/result, invalid regex, unknown capture groups, and duplicates.
#[test]
fn checks_config() {
    for bad in [
        json!({ "field": "", "pattern": "a" }),
        json!({ "field": "s", "pattern": "a", "result_field": " " }),
        json!({ "field": "s", "pattern": "[unclosed" }),
        json!({ "field": "s", "pattern": "(a)", "captures": [{ "name": "x", "group": 2 }] }),
        json!({ "field": "s", "pattern": "(a)", "captures": [{ "name": "x", "group": "missing" }] }),
        json!({ "field": "s", "pattern": "(a)", "captures": [{ "name": "match" }] }),
        json!({ "field": "s", "pattern": "(a)", "captures": [{ "name": "x", "type": "integer", "scale": 2 }] }),
    ] {
        let cfg: RegexEvaluationConfig = config(bad);
        assert!(RegexEvaluation::build(cfg).is_err());
    }
}

/// Evaluates full-match regex, extracts named & indexed typed captures, and handles nulls.
#[tokio::test]
async fn matches_and_extracts_typed_captures() {
    let raw: ArrayRef = Arc::new(StringArray::from(vec![
        Some("AB-42"),
        Some("cd-7"),
        Some("nope"),
        None,
    ]));
    let batch = RecordBatch::try_from_iter([("code", raw)]).expect("batch");

    let node = RegexEvaluation::build(config(json!({
        "field": "code",
        "pattern": "(?P<prefix>[a-z]+)-(\\d+)",
        "case_insensitive": true,
        "result_field": "ok",
        "captures": [
            { "name": "prefix", "group": "prefix" },
            { "name": "num", "group": 2, "type": "integer" }
        ]
    })))
    .expect("build");

    let out = collect(node, vec![batch]).await.expect("run");
    assert_eq!(out.len(), 1);
    let b = &out[0];
    let ok: Vec<bool> = b
        .column(1)
        .as_boolean()
        .iter()
        .map(|v| v.expect("b"))
        .collect();
    assert_eq!(ok, vec![true, true, false, false]);
    let prefixes: Vec<Option<&str>> = b.column(2).as_string::<i32>().iter().collect();
    assert_eq!(prefixes, vec![Some("AB"), Some("cd"), None, None]);
    let nums: Vec<Option<i64>> = b.column(3).as_primitive::<Int64Type>().iter().collect();
    assert_eq!(nums, vec![Some(42), Some(7), None, None]);
}

/// Partial match (`full_match: false`) and bad capture conversion routed to error link.
#[tokio::test]
async fn partial_match_and_rejects_bad_capture_type() {
    let raw: ArrayRef = Arc::new(StringArray::from(vec![
        Some("id=100"),
        Some("id=999999999999999999999999"),
    ]));
    let batch = RecordBatch::try_from_iter([("msg", raw)]).expect("batch");

    let node = RegexEvaluation::build(config(json!({
        "field": "msg",
        "pattern": "id=(\\d+)",
        "full_match": false,
        "captures": [{ "name": "id", "type": "integer" }]
    })))
    .expect("build");

    let done = run_detached_rejecting(node, Some(vec![batch]), Vec::new(), &[])
        .await
        .expect("run");
    assert_eq!(done.records_out, 1);
    assert_eq!(done.records_error, 1);
}
