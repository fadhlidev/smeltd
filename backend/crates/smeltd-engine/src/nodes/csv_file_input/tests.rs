//! Tests of `csv_file_input`: config checks, parsing and typing, plus the
//! helpers the failure tests in `failure_tests` share.

use std::path::{Path, PathBuf};

use arrow_array::RecordBatch;
use arrow_cast::display::{ArrayFormatter, FormatOptions};
use arrow_schema::DataType;
use serde_json::json;
use smeltd_core::Diagnostic;

use super::*;
use crate::nodes::testing::{collect, config};
use crate::pipeline::BATCH_ROWS;

/// Fresh empty folder for one test.
pub(super) fn temp_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("smeltd-csv-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("dir");
    dir
}

/// Writes `body` to `<temp>/<name>/data.csv` and returns its path.
pub(super) fn file(name: &str, body: &str) -> PathBuf {
    let path = temp_dir(name).join("data.csv");
    std::fs::write(&path, body).expect("write");
    path
}

/// Path as config text.
pub(super) fn text(p: &Path) -> String {
    p.to_str().expect("utf-8 path").to_owned()
}

/// Builds from JSON.
pub(super) fn build(v: serde_json::Value) -> Result<Box<dyn Node>, Diagnostic> {
    CsvFileInput::build(config(v))
}

/// `(summary, path)` of a build failure.
pub(super) fn problem(v: serde_json::Value) -> (String, String) {
    let Err(d) = build(v) else {
        panic!("config should fail")
    };
    let p = d.location.path.map(|p| p.to_string()).unwrap_or_default();
    (d.summary, p)
}

/// Column `c` as text, `null` for empty.
pub(super) fn col(b: &RecordBatch, c: usize) -> Vec<String> {
    let f = ArrayFormatter::try_new(
        b.column(c).as_ref(),
        &FormatOptions::default().with_null("null"),
    )
    .expect("formatter");
    (0..b.num_rows()).map(|r| f.value(r).to_string()).collect()
}

/// Runs a node built from `v` as a source.
pub(super) async fn run(v: serde_json::Value) -> Result<Vec<RecordBatch>, Diagnostic> {
    collect(build(v).expect("build"), Vec::new()).await
}

/// Records across all batches.
pub(super) fn rows(out: &[RecordBatch]) -> usize {
    out.iter().map(RecordBatch::num_rows).sum()
}

/// Header, typed fields, masks, and empty values as nulls.
#[tokio::test]
async fn reads_typed_fields() {
    let p = file(
        "typed",
        "id,name,born,amount,ok\n1,Ann,01/02/2024,10.5,true\n2,,15/03/2023,,false\n",
    );
    let out = run(json!({ "file": text(&p), "fields": [
        { "name": "id", "type": "integer" },
        { "name": "name" },
        { "name": "born", "type": "date", "format": { "mask": "%d/%m/%Y" } },
        { "name": "amount", "type": "big_number", "scale": 2 },
        { "name": "ok", "type": "boolean" }
    ] }))
    .await
    .expect("runs");
    assert_eq!(out.len(), 1);
    let b = &out[0];
    let s = b.schema();
    assert_eq!(s.field(0).data_type(), &DataType::Int64);
    assert_eq!(s.field(1).data_type(), &DataType::Utf8);
    assert_eq!(s.field(2).data_type(), &DataType::Date32);
    assert_eq!(s.field(3).data_type(), &DataType::Decimal128(38, 2));
    assert_eq!(s.field(4).data_type(), &DataType::Boolean);
    assert_eq!(col(b, 0), ["1", "2"]);
    assert_eq!(col(b, 1), ["Ann", "null"]);
    assert_eq!(col(b, 2), ["2024-02-01", "2023-03-15"]);
    assert_eq!(col(b, 3), ["10.50", "null"]);
    assert_eq!(col(b, 4), ["true", "false"]);
}

/// Fields are matched by position; the header line is skipped, not checked.
#[tokio::test]
async fn header_names_are_not_required_to_match() {
    let p = file("hdr", "a,b\nx,y\n");
    let out =
        run(json!({ "file": text(&p), "fields": [{ "name": "first" }, { "name": "second" }] }))
            .await
            .expect("runs");
    assert_eq!(out[0].schema().field(0).name(), "first");
    assert_eq!(col(&out[0], 1), ["y"]);
}

/// Without a header the first line is a record.
#[tokio::test]
async fn reads_without_header() {
    let p = file("nohdr", "x,1\ny,2");
    let out = run(json!({ "file": text(&p), "header": false, "fields": [
        { "name": "k" }, { "name": "n", "type": "integer" }
    ] }))
    .await
    .expect("runs");
    assert_eq!(col(&out[0], 0), ["x", "y"]);
    assert_eq!(col(&out[0], 1), ["1", "2"]);
}

/// Other delimiters and quotes; quoted values keep delimiters, line breaks
/// and doubled quotes; a byte order mark is dropped.
#[tokio::test]
async fn delimiter_and_quotes() {
    let p = file(
        "quotes",
        "\u{feff}a;b\n'x;1';'say ''hi''\nthere'\nplain;\"q\"\n",
    );
    let out = run(json!({ "file": text(&p), "delimiter": ";", "quote": "'",
        "fields": [{ "name": "a" }, { "name": "b" }] }))
    .await
    .expect("runs");
    assert_eq!(col(&out[0], 0), ["x;1", "plain"]);
    assert_eq!(col(&out[0], 1), ["say 'hi'\nthere", "\"q\""]);
}

/// A tab delimiter written as an escape in YAML/JSON.
#[tokio::test]
async fn tab_delimiter() {
    let p = file("tab", "a\tb\n1\t2\n");
    let out = run(json!({ "file": text(&p), "delimiter": "\t",
        "fields": [{ "name": "a" }, { "name": "b" }] }))
    .await
    .expect("runs");
    assert_eq!(col(&out[0], 1), ["2"]);
}

/// Records are sent in full batches; the last line may lack a line break,
/// even when it completes a batch exactly.
#[tokio::test]
async fn batches_and_last_line() {
    for (name, n) in [("full", BATCH_ROWS), ("more", 2 * BATCH_ROWS + 5)] {
        let body: String = std::iter::once("n\n".to_owned())
            .chain((0..n).map(|i| format!("{i}\n")))
            .collect();
        let p = file(name, body.trim_end());
        let out = run(json!({ "file": text(&p), "fields": [{ "name": "n", "type": "integer" }] }))
            .await
            .expect("runs");
        assert_eq!(rows(&out), n, "{name}");
        assert!(out.iter().all(|b| b.num_rows() <= BATCH_ROWS));
        let last = out.last().expect("batches");
        assert_eq!(
            col(last, 0).last().map(String::as_str),
            Some(&*(n - 1).to_string())
        );
    }
}

/// Small read chunks split records, quotes and line breaks anywhere; the
/// result is the same as one read.
#[tokio::test]
async fn small_chunks_give_the_same_records() {
    let body = "a,b\n\"x,\ny\",1\nlong value here,22\n,333\n";
    let p = file("chunks", body);
    let v = json!({ "file": text(&p), "fields": [{ "name": "a" }, { "name": "b", "type": "integer" }] });
    let whole = run(v.clone()).await.expect("runs");
    for chunk in [1, 2, 3, 7] {
        let Ok(node) = Reader::new(config(v.clone()), chunk) else {
            panic!("build")
        };
        let node = Box::new(node);
        let out = collect(node, Vec::new()).await.expect("runs");
        assert_eq!(out, whole, "chunk {chunk}");
    }
    assert_eq!(col(&whole[0], 0), ["x,\ny", "long value here", "null"]);
}

/// Blank lines are not records.
#[tokio::test]
async fn skips_blank_lines() {
    let p = file("blank", "a\n1\n\n2\n\n");
    let out = run(json!({ "file": text(&p), "fields": [{ "name": "a" }] }))
        .await
        .expect("runs");
    assert_eq!(col(&out[0], 0), ["1", "2"]);
}

/// Empty and header-only files send nothing.
#[tokio::test]
async fn empty_files() {
    for (name, body) in [("empty", ""), ("only", "a,b\n")] {
        let p = file(name, body);
        let out = run(json!({ "file": text(&p), "fields": [{ "name": "a" }, { "name": "b" }] }))
            .await
            .expect("runs");
        assert!(out.is_empty(), "{name}");
    }
}

/// Config problems point at the key at fault.
#[test]
fn config_checks() {
    let f = |fields: serde_json::Value| json!({ "file": "a.csv", "fields": fields });
    let cases = [
        (json!({ "file": " ", "fields": [{ "name": "a" }] }), "file"),
        (f(json!([])), "fields"),
        (f(json!([{ "name": "" }])), "fields[0].name"),
        (
            f(json!([{ "name": "a" }, { "name": "a" }])),
            "fields[1].name",
        ),
        (f(json!([{ "name": "a", "scale": 2 }])), "fields[0].scale"),
        (
            f(json!([{ "name": "a", "type": "big_number", "scale": 40 }])),
            "fields[0].scale",
        ),
        (
            f(json!([{ "name": "a", "type": "date", "format": { "mask": "%Q" } }])),
            "fields[0].format.mask",
        ),
        (
            json!({ "file": "a.csv", "delimiter": ";;", "fields": [{ "name": "a" }] }),
            "delimiter",
        ),
        (
            json!({ "file": "a.csv", "delimiter": "é", "fields": [{ "name": "a" }] }),
            "delimiter",
        ),
        (
            json!({ "file": "a.csv", "quote": "", "fields": [{ "name": "a" }] }),
            "quote",
        ),
        (
            json!({ "file": "a.csv", "delimiter": "'", "quote": "'", "fields": [{ "name": "a" }] }),
            "quote",
        ),
    ];
    for (v, at) in cases {
        let (summary, path) = problem(v.clone());
        assert_eq!(path, at, "{v}: {summary}");
    }
    assert!(
        build(f(
            json!([{ "name": "a", "type": "big_number", "scale": 0 }])
        ))
        .is_ok()
    );
}
