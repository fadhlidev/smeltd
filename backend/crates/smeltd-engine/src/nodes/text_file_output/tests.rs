//! Tests of `text_file_output`: layout options, field selection and
//! formats, character sets, gzip, append, and failures.

use std::io::Read;
use std::path::Path;
use std::sync::Arc;

use arrow_array::{ArrayRef, Date32Array, Float64Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use flate2::read::MultiGzDecoder;
use serde_json::{Value, json};
use smeltd_core::Diagnostic;

use super::*;
use crate::nodes::file_read::tests::{temp_dir, text};
use crate::nodes::testing::{collect, config, replans};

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
        Arc::new(StringArray::from(vec![Some("a;b \"q\""), None])),
        Arc::new(Float64Array::from(vec![1234.5, 0.25])),
        Arc::new(Date32Array::from(vec![19723, 19724])),
    ];
    RecordBatch::try_new(Arc::new(schema), cols).expect("batch")
}

/// Builds from JSON.
fn build(v: Value) -> Result<Box<dyn Node>, Diagnostic> {
    TextFileOutput::build(config(v))
}

/// Config `extra` writing to `path`.
fn cfg(path: &Path, extra: Value) -> Value {
    let mut v = json!({ "file": text(path) });
    v.as_object_mut()
        .expect("object")
        .extend(extra.as_object().expect("object").clone());
    v
}

/// Runs `extra` on `input`, writing `<dir>/out.txt`; returns the file
/// bytes and the forwarded batches.
async fn write(dir: &str, extra: Value, input: Vec<RecordBatch>) -> (Vec<u8>, Vec<RecordBatch>) {
    let path = temp_dir(&format!("tout-{dir}")).join("out.txt");
    let out = collect(build(cfg(&path, extra)).expect("build"), input)
        .await
        .expect("runs");
    (std::fs::read(&path).expect("written"), out)
}

/// Defaults: header, comma, quotes only where needed, empty nulls, LF;
/// records go on unchanged.
#[tokio::test]
async fn writes_delimited_text() {
    let (bytes, out) = write("plain", json!({}), vec![batch(), batch()]).await;
    let row = "1,\"a;b \"\"q\"\"\",1234.5,2024-01-01\n2,,0.25,2024-01-02\n";
    assert_eq!(
        String::from_utf8(bytes).expect("utf8"),
        format!("id,name,price,day\n{row}{row}")
    );
    assert_eq!(out, vec![batch(), batch()]);
}

/// Delimiter, quote, quote_all, null text, CRLF and no header.
#[tokio::test]
async fn layout_options() {
    let (bytes, _) = write(
        "layout",
        json!({ "header": false, "delimiter": ";", "quote": "'", "quote_all": true,
                "null": "NULL", "line_end": "crlf" }),
        vec![batch()],
    )
    .await;
    assert_eq!(
        String::from_utf8(bytes).expect("utf8"),
        "'1';'a;b \"q\"';'1234.5';'2024-01-01'\r\n'2';'NULL';'0.25';'2024-01-02'\r\n"
    );
}

/// `fields` picks and orders fields, and formats numbers and dates.
#[tokio::test]
async fn picks_and_formats_fields() {
    let (bytes, out) = write(
        "fields",
        json!({ "delimiter": ";", "fields": [
            { "name": "day", "format": { "mask": "%d/%m/%Y" } },
            { "name": "price", "format": { "mask": "#,##0.00", "decimal": ",", "grouping": "." } },
            { "name": "id" }
        ]}),
        vec![batch()],
    )
    .await;
    assert_eq!(
        String::from_utf8(bytes).expect("utf8"),
        "day;price;id\n01/01/2024;1.234,50;1\n02/01/2024;0,25;2\n"
    );
    assert_eq!(out, vec![batch()], "records go on unchanged");
}

/// No records: still a file, with the header when `fields` names it.
#[tokio::test]
async fn no_records() {
    let (bytes, out) = write(
        "none",
        json!({ "fields": [{ "name": "a" }, { "name": "b" }] }),
        vec![],
    )
    .await;
    assert_eq!(bytes, b"a,b\n");
    assert!(out.is_empty());
    let (bytes, _) = write("none-all", json!({}), vec![]).await;
    assert!(bytes.is_empty(), "no field names known");
}

/// Plan follows the incoming fields: reused while they stay, rebuilt
/// when they change.
#[tokio::test]
async fn replans_on_new_fields() {
    let path = temp_dir("tout-replan").join("out.txt");
    let node = build(cfg(&path, json!({ "fields": [{ "name": "id" }] }))).expect("build");
    replans(node, batch()).await;
    assert_eq!(
        std::fs::read_to_string(&path).expect("read"),
        "id\n1\n2\n1\n2\n1\n2\n"
    );
}

/// Character set and gzip together.
#[tokio::test]
async fn encodes_and_compresses() {
    let schema = Schema::new(vec![Field::new("s", DataType::Utf8, true)]);
    let b = RecordBatch::try_new(
        Arc::new(schema),
        vec![Arc::new(StringArray::from(vec!["café"])) as ArrayRef],
    )
    .expect("batch");
    let (bytes, _) = write(
        "gz",
        json!({ "encoding": "windows-1252", "compression": "gzip" }),
        vec![b],
    )
    .await;
    let mut plain = Vec::new();
    MultiGzDecoder::new(&bytes[..])
        .read_to_end(&mut plain)
        .expect("gunzip");
    assert_eq!(plain, b"s\ncaf\xe9\n");
}

/// Appending adds records and writes the header only into an empty file.
#[tokio::test]
async fn appends() {
    let path = temp_dir("tout-append").join("log.csv");
    let v = cfg(
        &path,
        json!({ "append": true, "fields": [{ "name": "id" }] }),
    );
    for _ in 0..2 {
        collect(build(v.clone()).expect("build"), vec![batch()])
            .await
            .expect("runs");
    }
    assert_eq!(
        std::fs::read_to_string(&path).expect("read"),
        "id\n1\n2\n1\n2\n"
    );
}

/// Config problems point at their key.
#[test]
fn rejects_bad_config() {
    let p = Path::new("x.csv");
    for (extra, key, words) in [
        (json!({ "delimiter": ";;" }), "delimiter", "one ASCII"),
        (json!({ "quote": "," }), "quote", "different"),
        (json!({ "encoding": "nope" }), "encoding", "character set"),
        (
            json!({ "fields": [{ "name": " " }] }),
            "fields[0].name",
            "needs",
        ),
        (
            json!({ "fields": [{ "name": "a" }, { "name": "a" }] }),
            "fields[1].name",
            "twice",
        ),
    ] {
        let Err(d) = build(cfg(p, extra)) else {
            panic!("{key} accepted")
        };
        assert!(d.summary.contains(words), "{key}: {}", d.summary);
        assert_eq!(
            d.location.path.as_ref().map(ToString::to_string).as_deref(),
            Some(key)
        );
    }
    let Err(d) = build(json!({ "file": " " })) else {
        panic!("empty file")
    };
    assert_eq!(
        d.location.path.as_ref().map(ToString::to_string).as_deref(),
        Some("file")
    );
}

/// Missing fields, misfit formats and unwritable values fail the node and
/// leave no file behind.
#[tokio::test]
async fn run_failures_leave_no_file() {
    let dir = temp_dir("tout-fail");
    let path = dir.join("out.txt");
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
