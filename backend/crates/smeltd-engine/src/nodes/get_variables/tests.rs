//! Tests of `get_variables`.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::{Array, Date32Array, Int64Array, RecordBatch, StringArray};
use chrono::NaiveDate;
use serde_json::{Value, json};
use smeltd_core::Diagnostic;

use super::*;
use crate::RunContext;
use crate::nodes::testing::{config, io};

/// Builds from JSON.
fn build(v: Value) -> Result<Box<dyn Node>, Diagnostic> {
    GetVariables::build(config(v))
}

/// Error of a failed build: summary and config path.
fn error(v: Value) -> (String, String) {
    match build(v) {
        Ok(_) => panic!("expected an error"),
        Err(d) => (d.summary, d.location.path.expect("path").to_string()),
    }
}

/// Run variables: process `HOME_REGION=eu`, `SMELTD_TOKEN=x`, parameter
/// `SINCE` and a given `N=7`.
fn vars() -> Arc<RunVars> {
    let ctx = RunContext::new()
        .with_process_env([
            ("HOME_REGION".to_owned(), "eu".to_owned()),
            ("SMELTD_TOKEN".to_owned(), "x".to_owned()),
        ])
        .with_params([("N".to_owned(), json!(7))]);
    let params = BTreeMap::from([("SINCE".to_owned(), json!("01/02/2024"))]);
    Arc::new(RunVars::new(ctx, params, "demo".into()))
}

/// Runs `node` with `vars` on `input` batches (none: as a source).
async fn run(
    node: Box<dyn Node>,
    vars: Arc<RunVars>,
    input: Vec<RecordBatch>,
) -> Result<Vec<RecordBatch>, Diagnostic> {
    let rx = (!input.is_empty()).then(|| {
        let (tx, rx) = async_channel::bounded(input.len());
        for b in input {
            tx.try_send(b).expect("capacity fits");
        }
        rx
    });
    let (mut io, out) = io(rx);
    io.vars = vars;
    node.run(io).await?;
    let mut batches = Vec::new();
    while let Ok(b) = out.try_recv() {
        batches.push(b);
    }
    Ok(batches)
}

/// Text of row `row` in the column named `name`.
fn text(b: &RecordBatch, name: &str, row: usize) -> Option<String> {
    let c = b.column_by_name(name).expect("column");
    let c = c.as_any().downcast_ref::<StringArray>().expect("text");
    c.is_valid(row).then(|| c.value(row).to_owned())
}

/// As a source the node sends one record with every variable, typed and
/// looked up like `${NAME}`; unknown and `SMELTD_*` variables are null.
#[tokio::test]
async fn source_sends_one_record() {
    let node = build(json!({"fields": [
        {"name": "region", "variable": "HOME_REGION"},
        {"name": "since", "variable": "SINCE", "type": "date", "format": {"mask": "%d/%m/%Y"}},
        {"name": "n", "variable": "N", "type": "integer"},
        {"name": "run", "variable": "run.name"},
        {"name": "missing", "variable": "NOPE", "type": "integer"},
        {"name": "token", "variable": "SMELTD_TOKEN"},
    ]}))
    .expect("build");
    let out = run(node, vars(), vec![]).await.expect("run");
    assert_eq!(out.len(), 1);
    let b = &out[0];
    assert_eq!(b.num_rows(), 1);
    assert_eq!(text(b, "region", 0).as_deref(), Some("eu"));
    let since = b
        .column(1)
        .as_any()
        .downcast_ref::<Date32Array>()
        .expect("date");
    assert_eq!(since.value_as_date(0), NaiveDate::from_ymd_opt(2024, 2, 1));
    let n = b
        .column(2)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("int");
    assert_eq!(n.value(0), 7);
    assert_eq!(text(b, "run", 0).as_deref(), Some("demo"));
    assert!(b.column(4).is_null(0));
    assert_eq!(text(b, "token", 0), None);
}

/// With input every record gets the values; a value set during the run wins.
#[tokio::test]
async fn stamps_every_record() {
    let node =
        build(json!({"fields": [{"name": "region", "variable": "HOME_REGION"}]})).expect("build");
    let v = vars();
    v.set("HOME_REGION", json!("us"));
    let ids: Arc<dyn Array> = Arc::new(Int64Array::from(vec![1, 2, 3]));
    let batch = RecordBatch::try_from_iter([("id", ids)]).expect("batch");
    let out = run(node, v, vec![batch.clone(), batch]).await.expect("run");
    assert_eq!(out.len(), 2);
    for b in &out {
        assert_eq!(b.num_columns(), 2);
        assert_eq!(b.num_rows(), 3);
        assert_eq!(text(b, "region", 2).as_deref(), Some("us"));
    }
}

/// A value that doesn't fit its type fails the run at the field's variable.
#[tokio::test]
async fn bad_value_points_at_the_variable() {
    let node = build(json!({"fields": [
        {"name": "ok", "variable": "N"},
        {"name": "region", "variable": "HOME_REGION", "type": "integer"},
    ]}))
    .expect("build");
    let Err(d) = run(node, vars(), vec![]).await else {
        panic!("expected an error");
    };
    assert_eq!(
        d.location.path.expect("path").to_string(),
        "fields[1].variable"
    );
    assert!(d.detail.expect("detail").contains("HOME_REGION"));
}

/// Text given from outside is read as the field's type, masks included.
#[test]
fn parses_given_text() {
    let plain = Format::default();
    assert_eq!(
        parse("7", ValueType::Integer, &plain).expect("int"),
        json!(7)
    );
    assert_eq!(
        parse("true", ValueType::Boolean, &plain).expect("bool"),
        json!(true)
    );
    let grouped = Format {
        mask: Some("#,##0.0".into()),
        ..Format::default()
    };
    assert_eq!(
        parse("1,234.5", ValueType::Number, &grouped).expect("num"),
        json!(1234.5)
    );
    assert!(parse("x", ValueType::Integer, &plain).is_err());
}

/// Config problems are found while building, at their paths.
#[test]
fn build_errors() {
    assert_eq!(
        error(json!({"fields": []})),
        ("Add at least one field.".into(), "fields".into())
    );
    assert_eq!(
        error(json!({"fields": [{"name": " ", "variable": "A"}]})).1,
        "fields[0].name"
    );
    let (msg, at) = error(json!({"fields": [
        {"name": "a", "variable": "A"}, {"name": "a", "variable": "B"}]}));
    assert!(msg.contains("added twice"), "{msg}");
    assert_eq!(at, "fields[1].name");
    let (msg, at) = error(json!({"fields": [{"name": "a", "variable": ""}]}));
    assert!(msg.contains("which variable"), "{msg}");
    assert_eq!(at, "fields[0].variable");
    let (_, at) = error(json!({"fields": [
        {"name": "a", "variable": "A", "type": "date", "format": {"mask": "%Q"}}]}));
    assert!(at.starts_with("fields[0].format"), "{at}");
}

/// The default type is text.
#[test]
fn defaults_to_text() {
    let c: GetVariablesConfig = config(json!({"fields": [{"name": "a", "variable": "A"}]}));
    assert_eq!(c.fields[0].ty, ValueType::String);
    assert_eq!(string_type(), ValueType::String);
}
