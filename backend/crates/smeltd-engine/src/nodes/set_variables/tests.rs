//! Tests of `set_variables`.

use std::sync::Arc;

use arrow_array::{
    ArrayRef, BooleanArray, Date32Array, Float64Array, Int64Array, RecordBatch, StringArray,
};
use serde_json::json;

use super::*;
use crate::nodes::testing::{config, io};
use crate::vars::RunVars;

/// Builds from JSON.
fn build(v: Value) -> Result<Box<dyn Node>, Diagnostic> {
    SetVariables::build(config(v))
}

/// Error of a failed build: summary and config path.
fn error(v: Value) -> (String, String) {
    match build(v) {
        Ok(_) => panic!("expected an error"),
        Err(d) => (d.summary, d.location.path.expect("path").to_string()),
    }
}

/// One-variable config for `variable`.
fn one(variable: &str) -> Value {
    json!({"variables": [{"field": "a", "variable": variable}]})
}

/// Batch with `id` (integer) holding `ids`, plus text, number, flag, date
/// and an all-null column, each as long as `ids`.
fn batch(ids: &[i64]) -> RecordBatch {
    let n = ids.len();
    let cols: Vec<(&str, ArrayRef)> = vec![
        ("id", Arc::new(Int64Array::from(ids.to_vec()))),
        ("name", Arc::new(StringArray::from(vec!["x"; n]))),
        ("price", Arc::new(Float64Array::from(vec![1.5; n]))),
        ("ok", Arc::new(BooleanArray::from(vec![true; n]))),
        ("day", Arc::new(Date32Array::from(vec![19_754; n]))),
        ("gone", Arc::new(Int64Array::from(vec![None; n]))),
    ];
    RecordBatch::try_from_iter(cols).expect("batch")
}

/// Runs `node` on `input`; returns the variables, what it sent, and the result.
async fn run(
    node: Box<dyn Node>,
    input: Vec<RecordBatch>,
) -> (Arc<RunVars>, usize, Result<(), Diagnostic>) {
    let (tx, rx) = async_channel::bounded(input.len().max(1));
    for b in input {
        tx.try_send(b).expect("capacity fits");
    }
    drop(tx);
    let (mut io, out) = io(Some(rx));
    let vars = Arc::new(RunVars::default());
    io.vars = Arc::clone(&vars);
    let result = node.run(io).await;
    let mut rows = 0;
    while let Ok(b) = out.try_recv() {
        rows += b.num_rows();
    }
    (vars, rows, result)
}

/// The one record's values are set, typed, and the record passes on.
#[tokio::test]
async fn sets_values_of_the_record() {
    let node = build(json!({"variables": [
        {"field": "id", "variable": "ID"},
        {"field": "name", "variable": "NAME"},
        {"field": "price", "variable": "PRICE"},
        {"field": "ok", "variable": "OK"},
        {"field": "day", "variable": "DAY"},
        {"field": "gone", "variable": "GONE"},
    ]}))
    .expect("build");
    let empty = batch(&[]);
    let (vars, rows, result) = run(node, vec![empty.clone(), batch(&[4]), empty]).await;
    result.expect("run");
    assert_eq!(rows, 1);
    assert_eq!(vars.get("ID"), Some(json!(4)));
    assert_eq!(vars.get("NAME"), Some(json!("x")));
    assert_eq!(vars.get("PRICE"), Some(json!(1.5)));
    assert_eq!(vars.get("OK"), Some(json!(true)));
    assert_eq!(vars.get("DAY"), Some(json!("2024-02-01")));
    assert_eq!(vars.get("GONE"), Some(Value::Null));
}

/// No record sets nothing and isn't an error.
#[tokio::test]
async fn no_record_sets_nothing() {
    let node = build(json!({"variables": [{"field": "id", "variable": "ID"}]})).expect("build");
    let (vars, rows, result) = run(node, vec![]).await;
    result.expect("run");
    assert_eq!((rows, vars.get("ID")), (0, None));
}

/// More than one record fails, in one batch or across batches, setting nothing.
#[tokio::test]
async fn more_than_one_record_fails() {
    for input in [vec![batch(&[1, 2])], vec![batch(&[1]), batch(&[2])]] {
        let node = build(json!({"variables": [{"field": "id", "variable": "ID"}]})).expect("build");
        let (vars, _, result) = run(node, input).await;
        let d = result.expect_err("too many");
        assert!(d.summary.contains("more than one record"), "{}", d.summary);
        assert_eq!(vars.get("ID"), None);
    }
}

/// A missing field fails at its config path.
#[tokio::test]
async fn missing_field_fails() {
    let node = build(json!({"variables": [
        {"field": "id", "variable": "ID"}, {"field": "nope", "variable": "X"}]}))
    .expect("build");
    let (_, _, result) = run(node, vec![batch(&[1])]).await;
    let d = result.expect_err("missing");
    assert_eq!(
        d.location.path.expect("path").to_string(),
        "variables[1].field"
    );
}

/// Config problems are found while building, at their paths.
#[test]
fn build_errors() {
    assert_eq!(
        error(json!({"variables": []})),
        ("Add at least one variable.".into(), "variables".into())
    );
    assert_eq!(
        error(json!({"variables": [{"field": "", "variable": "A"}]})).1,
        "variables[0].field"
    );
    let (msg, at) = error(one("run.id"));
    assert!(msg.contains("set by smeltd itself"), "{msg}");
    assert_eq!(at, "variables[0].variable");
    assert!(error(one("1x")).0.contains("isn't a variable name"));
    assert!(error(one("a-b")).0.contains("isn't a variable name"));
    assert!(error(one("SMELTD_TOKEN")).0.contains("kept for smeltd"));
    let (msg, at) = error(json!({"variables": [
        {"field": "a", "variable": "A"}, {"field": "b", "variable": "A"}]}));
    assert!(msg.contains("set twice"), "{msg}");
    assert_eq!(at, "variables[1].variable");
    assert!(build(one("_ok1")).is_ok());
}
