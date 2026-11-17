//! Tests of `json_output`: layouts, blocks, the per-record field, field
//! selection, value types, append, and failures.

use std::path::Path;
use std::sync::Arc;

use arrow_array::{
    ArrayRef, BinaryArray, BooleanArray, Date32Array, Float64Array, Int64Array, RecordBatch,
    StringArray,
};
use arrow_schema::{DataType, Field, Schema};
use serde_json::{Value, json};
use smeltd_core::{Diagnostic, ValueType};

use super::*;
use crate::nodes::file_read::tests::{temp_dir, text};
use crate::nodes::testing::{collect, config, replans};
use crate::types;

/// Two records: id, name (one null), price, day.
fn batch() -> RecordBatch {
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("name", DataType::Utf8, true),
        Field::new("price", DataType::Float64, true),
        Field::new("day", DataType::Date32, true),
    ]);
    let cols: Vec<ArrayRef> = vec![
        Arc::new(Int64Array::from(vec![1, 2])),
        Arc::new(StringArray::from(vec![Some("a \"q\""), None])),
        Arc::new(Float64Array::from(vec![1234.5, 0.25])),
        Arc::new(Date32Array::from(vec![19723, 19724])),
    ];
    RecordBatch::try_new(Arc::new(schema), cols).expect("batch")
}

/// Builds from JSON.
fn build(v: Value) -> Result<Box<dyn Node>, Diagnostic> {
    JsonOutput::build(config(v))
}

/// Config `extra` writing to `path`.
fn cfg(path: &Path, extra: Value) -> Value {
    let mut v = json!({ "file": text(path) });
    v.as_object_mut()
        .expect("object")
        .extend(extra.as_object().expect("object").clone());
    v
}

/// Runs `extra` on `input`, writing `<dir>/out.json`; returns the file
/// text and the forwarded batches.
async fn write(dir: &str, extra: Value, input: Vec<RecordBatch>) -> (String, Vec<RecordBatch>) {
    let path = temp_dir(&format!("jout-{dir}")).join("out.json");
    let out = collect(build(cfg(&path, extra)).expect("build"), input)
        .await
        .expect("runs");
    (std::fs::read_to_string(&path).expect("written"), out)
}

/// Defaults: one array across batches, nulls written, typed values;
/// records go on unchanged.
#[tokio::test]
async fn writes_an_array() {
    let (text, out) = write("array", json!({}), vec![batch(), batch()]).await;
    let row = r#"{"id":1,"name":"a \"q\"","price":1234.5,"day":"2024-01-01"},{"id":2,"name":null,"price":0.25,"day":"2024-01-02"}"#;
    assert_eq!(text, format!("[{row},{row}]"));
    assert_eq!(out, vec![batch(), batch()]);
}

/// `lines` writes one object per line; `nulls: false` leaves keys out.
#[tokio::test]
async fn writes_lines() {
    let (text, _) = write(
        "lines",
        json!({ "layout": "lines", "nulls": false, "fields": [{ "name": "name" }] }),
        vec![batch()],
    )
    .await;
    assert_eq!(text, "{\"name\":\"a \\\"q\\\"\"}\n{}\n");
}

/// `block` wraps the array in an object; no records give an empty one.
#[tokio::test]
async fn blocks_and_no_records() {
    let (text, _) = write(
        "block",
        json!({ "block": "rows", "fields": [{ "name": "id" }] }),
        vec![batch()],
    )
    .await;
    assert_eq!(text, r#"{"rows":[{"id":1},{"id":2}]}"#);
    let (text, out) = write("empty", json!({ "block": "a\"b" }), vec![]).await;
    assert_eq!(text, r#"{"a\"b":[]}"#);
    assert!(out.is_empty());
    let (text, _) = write("empty-lines", json!({ "layout": "lines" }), vec![]).await;
    assert_eq!(text, "");
}

/// `key` renames, `format` writes text with a mask, order follows `fields`.
#[tokio::test]
async fn picks_renames_and_formats() {
    let (text, _) = write(
        "fields",
        json!({ "fields": [
            { "name": "day", "format": { "mask": "%d/%m/%Y" } },
            { "name": "price", "key": "amount", "format": { "mask": "#,##0.00" } },
            { "name": "id", "key": "n" }
        ]}),
        vec![batch()],
    )
    .await;
    assert_eq!(
        text,
        r#"[{"day":"01/01/2024","amount":"1,234.50","n":1},{"day":"02/01/2024","amount":"0.25","n":2}]"#
    );
}

/// Booleans, binary as hex, and `json` fields written as their JSON.
#[tokio::test]
async fn value_types() {
    let schema = Schema::new(vec![
        Field::new("ok", DataType::Boolean, true),
        Field::new("raw", DataType::Binary, true),
        types::field("doc", ValueType::Json, None),
    ]);
    let cols: Vec<ArrayRef> = vec![
        Arc::new(BooleanArray::from(vec![true])),
        Arc::new(BinaryArray::from(vec![&b"\x01\xff"[..]])),
        Arc::new(StringArray::from(vec![r#"{"a":[1,2]}"#])),
    ];
    let b = RecordBatch::try_new(Arc::new(schema), cols).expect("batch");
    let (text, _) = write("types", json!({}), vec![b]).await;
    assert_eq!(text, r#"[{"ok":true,"raw":"01ff","doc":{"a":[1,2]}}]"#);
}

/// `output_field` adds each record's JSON, with or without a file.
#[tokio::test]
async fn adds_a_json_field() {
    let node =
        build(json!({ "output_field": "doc", "fields": [{ "name": "id" }] })).expect("build");
    let input = batch();
    let out = collect(node, vec![input.clone()]).await.expect("runs");
    let f = out[0].schema().field(4).clone();
    assert_eq!(types::value_type(&f), Some(ValueType::Json));
    let docs = out[0]
        .column(4)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("text");
    assert_eq!(
        docs.iter().collect::<Vec<_>>(),
        [Some(r#"{"id":1}"#), Some(r#"{"id":2}"#)]
    );
    assert!(
        Arc::ptr_eq(out[0].column(0), input.column(0)),
        "incoming fields shared"
    );
    let (text, out) = write(
        "both",
        json!({ "output_field": "doc", "layout": "lines" }),
        vec![batch()],
    )
    .await;
    assert_eq!(text.lines().count(), 2);
    assert_eq!(out[0].num_columns(), 5);
}

/// Plan follows the incoming fields.
#[tokio::test]
async fn replans_on_new_fields() {
    let path = temp_dir("jout-replan").join("out.json");
    let node = build(cfg(
        &path,
        json!({ "layout": "lines", "fields": [{ "name": "id" }] }),
    ))
    .expect("build");
    replans(node, batch()).await;
    assert_eq!(
        std::fs::read_to_string(&path)
            .expect("read")
            .lines()
            .count(),
        6
    );
}

/// Appending adds lines to the end.
#[tokio::test]
async fn appends_lines() {
    let path = temp_dir("jout-append").join("log.jsonl");
    let v = cfg(
        &path,
        json!({ "layout": "lines", "append": true, "fields": [{ "name": "id" }] }),
    );
    for _ in 0..2 {
        collect(build(v.clone()).expect("build"), vec![batch()])
            .await
            .expect("runs");
    }
    assert_eq!(
        std::fs::read_to_string(&path).expect("read"),
        "{\"id\":1}\n{\"id\":2}\n{\"id\":1}\n{\"id\":2}\n"
    );
}

/// Config problems point at their key.
#[test]
fn rejects_bad_config() {
    let p = Path::new("x.json");
    for (v, key, words) in [
        (json!({}), ".", "Nothing to write"),
        (json!({ "file": " " }), "file", "empty"),
        (json!({ "output_field": "" }), "output_field", "empty"),
        (cfg(p, json!({ "block": "" })), "block", "empty"),
        (
            cfg(p, json!({ "layout": "lines", "block": "b" })),
            "block",
            "lines",
        ),
        (cfg(p, json!({ "append": true })), "append", "lines"),
        (
            cfg(p, json!({ "encoding": "nope" })),
            "encoding",
            "character set",
        ),
        (
            cfg(
                p,
                json!({ "fields": [{ "name": "a" }, { "name": "b", "key": "a" }] }),
            ),
            "fields[1].key",
            "\"a\"",
        ),
    ] {
        let Err(d) = build(v) else {
            panic!("{key} accepted")
        };
        assert!(d.summary.contains(words), "{key}: {}", d.summary);
        assert_eq!(
            d.location
                .path
                .as_ref()
                .map(ToString::to_string)
                .unwrap_or_default(),
            key
        );
    }
}

/// Missing fields, misfit formats and unwritable characters fail the
/// node and leave no file behind.
#[tokio::test]
async fn run_failures_leave_no_file() {
    let dir = temp_dir("jout-fail");
    let path = dir.join("out.json");
    for (extra, words) in [
        (
            json!({ "fields": [{ "name": "nam" }] }),
            "Did you mean \"name\"",
        ),
        (
            json!({ "fields": [{ "name": "name", "format": { "mask": "%d" } }] }),
            "text",
        ),
        (json!({ "encoding": "latin1" }), "\"\u{2713}\""),
    ] {
        let schema = batch().schema();
        let mut cols = batch().columns().to_vec();
        cols[1] = Arc::new(StringArray::from(vec![Some("ok \u{2713}"), None]));
        let b = RecordBatch::try_new(schema, cols).expect("batch");
        let Err(d) = collect(build(cfg(&path, extra)).expect("build"), vec![b]).await else {
            panic!("{words}")
        };
        assert!(
            d.summary.contains(words) || format!("{d:?}").contains(words),
            "{d:?}"
        );
        assert!(
            std::fs::read_dir(&dir).expect("dir").next().is_none(),
            "no file left"
        );
    }
}
