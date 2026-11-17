//! Tests of `json_input` over a field of incoming records.

use std::sync::Arc;

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use serde_json::json;
use smeltd_core::Diagnostic;
use smeltd_spec::Movement;

use super::*;
use crate::nodes::file_read::tests::col;
use crate::nodes::testing::{collect, config, io, replans};
use crate::pipeline::{ERROR_CODE, ERROR_FIELD, ERROR_MESSAGE, Output};

/// Records with an `id` and a `doc` text field holding `docs`.
fn batch(docs: &[Option<&str>]) -> RecordBatch {
    let ids: Vec<i64> = (1..=docs.len() as i64).collect();
    RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("doc", DataType::Utf8, true),
        ])),
        vec![
            Arc::new(Int64Array::from(ids)) as ArrayRef,
            Arc::new(StringArray::from(docs.to_vec())),
        ],
    )
    .expect("batch")
}

/// Node pulling `items[*].n` (an integer) out of `doc`.
fn node() -> Box<dyn Node> {
    JsonInput::build(config(json!({ "source_field": "doc", "fields": [
        { "name": "n", "path": "$.items[*].n", "type": "integer" },
        { "name": "tag", "path": "$.tags[*]" }
    ] })))
    .expect("build")
}

/// Runs [`node`] with an error link; returns (passed, rejected).
async fn run_linked(input: RecordBatch) -> (Vec<RecordBatch>, Vec<RecordBatch>) {
    let (tx, rx) = async_channel::bounded(1);
    tx.try_send(input).expect("fits");
    drop(tx);
    let (mut nio, out) = io(Some(rx));
    let mut output = Output::new(Movement::Copy, Arc::default());
    let (ok_tx, ok_rx) = async_channel::bounded(8);
    let (err_tx, err_rx) = async_channel::bounded(8);
    output.connect(None, ok_tx);
    output.connect_error(vec![err_tx]);
    nio.output = output;
    drop(out);
    node().run(nio).await.expect("runs");
    let drain = |rx: async_channel::Receiver<RecordBatch>| {
        let mut v = Vec::new();
        while let Ok(b) = rx.try_recv() {
            v.push(b);
        }
        v
    };
    (drain(ok_rx), drain(err_rx))
}

/// Each record repeats once per record found in its document; documents
/// finding nothing, and null ones, keep their record with nulls.
#[tokio::test]
async fn expands_documents() {
    let input = batch(&[
        Some(r#"{ "tags": ["t"], "items": [{ "n": 1 }, { "n": 2 }] }"#),
        Some("{}"),
        None,
        Some(r#"{ "items": [{ "n": 3 }] }"#),
    ]);
    let out = collect(node(), vec![input]).await.expect("runs");
    assert_eq!(out.len(), 1);
    let b = &out[0];
    assert_eq!(b.schema().field(2).data_type(), &DataType::Int64);
    assert_eq!(col(b, 0), ["1", "1", "2", "3", "4"]);
    assert_eq!(col(b, 2), ["1", "2", "null", "null", "3"]);
    assert_eq!(col(b, 3), ["t", "t", "null", "null", "null"]);
}

/// Bad documents and bad values go down the error link, the rest on.
#[tokio::test]
async fn rejects_bad_records() {
    let input = batch(&[
        Some("{ nope"),
        Some(r#"{ "items": [{ "n": "x" }, { "n": 5 }] }"#),
        Some(r#"{ "tags": ["a", "b"], "items": [{ "n": 1 }, { "n": 2 }, { "n": 3 }] }"#),
    ]);
    let (ok, bad) = run_linked(input).await;
    assert_eq!(ok.len(), 1);
    assert_eq!(col(&ok[0], 2), ["5"]);
    assert_eq!(bad.len(), 2, "documents first, then values");
    let named = |b: &RecordBatch, name: &str| col(b, b.schema().index_of(name).expect(name));
    let docs = &bad[0];
    assert_eq!(col(docs, 0), ["1", "3"]);
    assert_eq!(named(docs, ERROR_CODE), ["bad_json", "bad_layout"]);
    assert_eq!(named(docs, ERROR_FIELD), ["doc", "doc"]);
    let messages = named(docs, ERROR_MESSAGE);
    assert!(
        messages[0].starts_with("\"doc\" isn't valid JSON. (line 1"),
        "{messages:?}"
    );
    assert!(messages[1].contains("don't line up"), "{messages:?}");
    let values = &bad[1];
    assert_eq!(col(values, 0), ["2"]);
    assert_eq!(named(values, "n"), ["x"]);
    assert_eq!(named(values, ERROR_CODE), ["bad_value"]);
    assert_eq!(named(values, ERROR_FIELD), ["n"]);
    assert!(named(values, ERROR_MESSAGE)[0].contains("(record 1)"));
}

/// Incoming field mistakes are found once the fields are known.
#[tokio::test]
async fn field_mistakes() {
    let run = |v: serde_json::Value, input: RecordBatch| async move {
        let d: Diagnostic = collect(JsonInput::build(config(v)).expect("build"), vec![input])
            .await
            .expect_err("fails");
        (
            d.summary,
            d.location.path.map(|p| p.to_string()).unwrap_or_default(),
        )
    };
    let input = batch(&[Some("{}")]);
    let (s, at) = run(
        json!({ "source_field": "dco", "fields": [{ "name": "a", "path": "$.a" }] }),
        input.clone(),
    )
    .await;
    assert!(s.contains("no field \"dco\""), "{s}");
    assert_eq!(at, "source_field");
    let (s, at) = run(
        json!({ "source_field": "id", "fields": [{ "name": "a", "path": "$.a" }] }),
        input.clone(),
    )
    .await;
    assert!(s.contains("must be a text field"), "{s}");
    assert_eq!(at, "source_field");
    let (s, at) = run(
        json!({ "source_field": "doc", "fields": [{ "name": "id", "path": "$.a" }] }),
        input,
    )
    .await;
    assert!(s.contains("already have a field \"id\""), "{s}");
    assert_eq!(at, "fields[0].name");
    let d = collect(
        node(),
        vec![batch(&[Some(r#"{ "items": [{ "n": "x" }] }"#)])],
    )
    .await
    .expect_err("no error link");
    assert!(d.summary.contains("record 1"), "{d:?}");
}

/// The plan is built once per layout of incoming fields.
#[tokio::test]
async fn replans_on_new_fields() {
    replans(node(), batch(&[Some(r#"{ "items": [{ "n": 1 }] }"#), None])).await;
}
