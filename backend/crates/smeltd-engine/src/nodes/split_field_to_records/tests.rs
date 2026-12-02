//! Tests of `split_field_to_records`.

use std::sync::Arc;

use arrow_array::{Array, ArrayRef, Int64Array, LargeStringArray, RecordBatch, StringArray};
use arrow_schema::DataType;
use serde_json::json;
use smeltd_core::Diagnostic;

use super::*;
use crate::nodes::testing::{collect, config, io, replans};

/// Builds from JSON.
fn build(v: serde_json::Value) -> Result<Box<dyn Node>, Diagnostic> {
    SplitFieldToRecords::build(config(v))
}

/// Batch of named columns.
fn batch(cols: Vec<(&str, ArrayRef)>) -> RecordBatch {
    RecordBatch::try_from_iter(cols).expect("batch")
}

/// Orders with a `tags` text field: two tags, null, empty, one tag.
fn orders() -> RecordBatch {
    batch(vec![
        ("id", Arc::new(Int64Array::from(vec![1, 2, 3, 4]))),
        (
            "tags",
            Arc::new(StringArray::from(vec![
                Some("red;blue"),
                None,
                Some(""),
                Some("green"),
            ])),
        ),
        ("qty", Arc::new(Int64Array::from(vec![5, 6, 7, 8]))),
    ])
}

/// Column `name` of every output batch, each value as text.
fn texts(out: &[RecordBatch], name: &str) -> Vec<Option<String>> {
    out.iter()
        .flat_map(|b| {
            let a = b.column_by_name(name).expect("field").clone();
            let a = arrow_cast::cast(&a, &DataType::Utf8).expect("as text");
            let a = a
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("utf8")
                .clone();
            (0..a.len()).map(move |i| a.is_valid(i).then(|| a.value(i).to_owned()))
        })
        .collect()
}

/// `Some` of each text, `None` for `"-"`.
fn want(v: &[&str]) -> Vec<Option<String>> {
    v.iter()
        .map(|s| (*s != "-").then(|| (*s).to_owned()))
        .collect()
}

/// Field names of the first output batch.
fn names(out: &[RecordBatch]) -> Vec<String> {
    out[0]
        .schema()
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect()
}

/// Runs `v` on `input`.
async fn run(v: serde_json::Value, input: RecordBatch) -> Vec<RecordBatch> {
    collect(build(v).expect("builds"), vec![input])
        .await
        .expect("runs")
}

/// The error a config gives when built.
fn build_err(v: serde_json::Value) -> Diagnostic {
    build(v.clone())
        .err()
        .unwrap_or_else(|| panic!("{v} builds"))
}

/// The error a config gives when run on `input`.
async fn run_err(v: serde_json::Value, input: RecordBatch) -> Diagnostic {
    collect(build(v).expect("builds"), vec![input])
        .await
        .expect_err("fails")
}

/// Path of a diagnostic, as text.
fn path(d: &Diagnostic) -> String {
    format!("{:?}", d.location.path)
}

/// Parts replace the field in place; null stays one null record, empty
/// text one empty record.
#[tokio::test]
async fn splits_in_place() {
    let out = run(json!({ "field": "tags", "separator": ";" }), orders()).await;
    assert_eq!(names(&out), ["id", "tags", "qty"]);
    assert_eq!(texts(&out, "id"), want(&["1", "1", "2", "3", "4"]));
    assert_eq!(
        texts(&out, "tags"),
        want(&["red", "blue", "-", "", "green"])
    );
    assert_eq!(texts(&out, "qty"), want(&["5", "5", "6", "7", "8"]));
    assert_eq!(out[0].schema().field(1).data_type(), &DataType::Utf8);
}

/// A target keeps the field and adds the part after it; the index counts
/// from 1 and is null for a null field.
#[tokio::test]
async fn target_and_index() {
    let out = run(
        json!({ "field": "tags", "separator": ";", "target": "tag", "index_field": "n" }),
        orders(),
    )
    .await;
    assert_eq!(names(&out), ["id", "tags", "qty", "tag", "n"]);
    assert_eq!(
        texts(&out, "tags"),
        want(&["red;blue", "red;blue", "-", "", "green"])
    );
    assert_eq!(texts(&out, "tag"), want(&["red", "blue", "-", "", "green"]));
    assert_eq!(texts(&out, "n"), want(&["1", "2", "-", "1", "1"]));
    assert_eq!(out[0].schema().field(4).data_type(), &DataType::Int64);
}

/// Empty parts are kept by default and dropped with `skip_empty`; a value
/// with only empty parts still gives one null record.
#[tokio::test]
async fn empty_parts() {
    let input = batch(vec![(
        "tags",
        Arc::new(StringArray::from(vec![Some("a;;b;"), Some(";;"), Some("")])),
    )]);
    let out = run(
        json!({ "field": "tags", "separator": ";", "index_field": "n" }),
        input.clone(),
    )
    .await;
    assert_eq!(
        texts(&out, "tags"),
        want(&["a", "", "b", "", "", "", "", ""])
    );
    assert_eq!(
        texts(&out, "n"),
        want(&["1", "2", "3", "4", "1", "2", "3", "1"])
    );
    let out = run(
        json!({ "field": "tags", "separator": ";", "index_field": "n", "skip_empty": true }),
        input,
    )
    .await;
    assert_eq!(texts(&out, "tags"), want(&["a", "b", "-", "-"]));
    assert_eq!(texts(&out, "n"), want(&["1", "2", "-", "-"]));
}

/// A regex separator; without `regex`, the same text is plain.
#[tokio::test]
async fn regex_separator() {
    let input = batch(vec![(
        "tags",
        Arc::new(StringArray::from(vec!["a, b ,c", "x.y"])),
    )]);
    let out = run(
        json!({ "field": "tags", "separator": r"\s*,\s*", "regex": true }),
        input.clone(),
    )
    .await;
    assert_eq!(texts(&out, "tags"), want(&["a", "b", "c", "x.y"]));
    let out = run(json!({ "field": "tags", "separator": "." }), input).await;
    assert_eq!(texts(&out, "tags"), want(&["a, b ,c", "x", "y"]));
}

/// Multi-character text separators and large text work.
#[tokio::test]
async fn long_separator_and_large_text() {
    let input = batch(vec![(
        "tags",
        Arc::new(LargeStringArray::from(vec!["a::b::c"])) as ArrayRef,
    )]);
    let out = run(json!({ "field": "tags", "separator": "::" }), input).await;
    assert_eq!(texts(&out, "tags"), want(&["a", "b", "c"]));
    assert_eq!(out[0].schema().field(0).data_type(), &DataType::Utf8);
}

/// Bad names and separators are refused when built.
#[test]
fn checks_config() {
    let cases = [
        (json!({ "field": " ", "separator": ";" }), "field"),
        (json!({ "field": "t", "separator": "" }), "separator"),
        (
            json!({ "field": "t", "separator": ";", "target": "" }),
            "target",
        ),
        (
            json!({ "field": "t", "separator": ";", "index_field": " " }),
            "index_field",
        ),
        (
            json!({ "field": "t", "separator": ";", "index_field": "t" }),
            "index_field",
        ),
        (
            json!({ "field": "t", "separator": ";", "target": "p", "index_field": "p" }),
            "index_field",
        ),
        (
            json!({ "field": "t", "separator": "(", "regex": true }),
            "separator",
        ),
        (
            json!({ "field": "t", "separator": "x*", "regex": true }),
            "separator",
        ),
    ];
    for (v, key) in cases {
        let e = build_err(v.clone());
        assert!(path(&e).contains(key), "{v}: {e:?}");
    }
    let e = build_err(json!({ "field": "t", "separator": "(", "regex": true }));
    assert!(e.detail.is_some());
    assert!(
        build(json!({ "field": "t", "separator": "(", "regex": false })).is_ok(),
        "plain text needs no valid pattern"
    );
}

/// Missing or non-text fields and name clashes are refused per incoming
/// fields.
#[tokio::test]
async fn checks_fields() {
    let e = run_err(json!({ "field": "nope", "separator": ";" }), orders()).await;
    assert!(path(&e).contains("field"), "{e:?}");
    let e = run_err(json!({ "field": "qty", "separator": ";" }), orders()).await;
    assert!(e.summary.contains("not text"), "{e:?}");
    assert!(path(&e).contains("field"));
    let e = run_err(
        json!({ "field": "tags", "separator": ";", "target": "id" }),
        orders(),
    )
    .await;
    assert!(path(&e).contains("target"), "{e:?}");
    let e = run_err(
        json!({ "field": "tags", "separator": ";", "index_field": "qty" }),
        orders(),
    )
    .await;
    assert!(path(&e).contains("index_field"), "{e:?}");
    let json_text = batch(vec![(
        "tags",
        Arc::new(StringArray::from(vec!["[]"])) as ArrayRef,
    )]);
    let tagged = json_text
        .schema()
        .field(0)
        .clone()
        .with_metadata([(crate::types::TYPE_KEY.to_owned(), "json".to_owned())].into());
    let json_text = RecordBatch::try_new(
        Arc::new(arrow_schema::Schema::new(vec![tagged])),
        json_text.columns().to_vec(),
    )
    .expect("batch");
    let e = run_err(json!({ "field": "tags", "separator": ";" }), json_text).await;
    assert!(e.summary.contains("not text"), "{e:?}");
}

/// Unknown keys are refused; options default off.
#[test]
fn parses_config() {
    let parsed: SplitToRecordsConfig =
        serde_json::from_value(json!({ "field": "t", "separator": ";" })).expect("parses");
    assert!(!parsed.regex && !parsed.skip_empty);
    assert!(parsed.target.is_none() && parsed.index_field.is_none());
    assert!(
        serde_json::from_value::<SplitToRecordsConfig>(
            json!({ "field": "t", "separator": ";", "into": "x" })
        )
        .is_err()
    );
}

/// No input: no output; an empty batch gives an empty batch of the output
/// fields.
#[tokio::test]
async fn empty_input() {
    let v = json!({ "field": "tags", "separator": ";", "target": "tag" });
    let out = collect(build(v.clone()).expect("builds"), Vec::new())
        .await
        .expect("runs");
    assert!(out.is_empty());
    let out = run(v, orders().slice(0, 0)).await;
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].num_rows(), 0);
    assert_eq!(names(&out), ["id", "tags", "qty", "tag"]);
}

/// A batch whose parts pass the batch size is sent in several batches.
#[tokio::test]
async fn big_batches_are_split() {
    let rows = crate::pipeline::BATCH_ROWS;
    let input = batch(vec![
        (
            "id",
            Arc::new(Int64Array::from_iter_values((0..rows).map(|i| i as i64))),
        ),
        (
            "tags",
            Arc::new(StringArray::from_iter_values((0..rows).map(|_| "a;b;c"))),
        ),
    ]);
    let out = run(
        json!({ "field": "tags", "separator": ";", "index_field": "n" }),
        input,
    )
    .await;
    assert!(out.len() > 1);
    assert!(out.iter().all(|b| b.num_rows() <= rows));
    assert_eq!(
        out.iter().map(RecordBatch::num_rows).sum::<usize>(),
        3 * rows
    );
    let ids = texts(&out, "id");
    assert_eq!(ids[3 * rows - 1], Some((rows - 1).to_string()));
    let n = texts(&out, "n");
    assert_eq!(n[3 * rows - 1].as_deref(), Some("3"));
}

/// A new set of incoming fields gets a new plan.
#[tokio::test]
async fn replans_on_new_fields() {
    replans(
        build(json!({ "field": "tags", "separator": ";", "target": "tag" })).expect("builds"),
        orders(),
    )
    .await;
}

/// Stops when the output closes.
#[tokio::test]
async fn stops_when_output_closes() {
    let node = build(json!({ "field": "tags", "separator": ";" })).expect("builds");
    let (tx, rx) = async_channel::bounded(2);
    for _ in 0..2 {
        tx.try_send(orders()).expect("fits");
    }
    drop(tx);
    let (io, out) = io(Some(rx));
    drop(out);
    node.run(io).await.expect("ends cleanly");
}
