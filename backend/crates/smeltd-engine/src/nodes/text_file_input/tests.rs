//! Tests of `text_file_input`: both record formats, character sets,
//! gzip, file patterns, plus helpers the failure tests share.

use std::io::Write;
use std::path::PathBuf;

use arrow_array::RecordBatch;
use arrow_schema::DataType;
use flate2::Compression;
use flate2::write::GzEncoder;
use serde_json::json;
use smeltd_core::Diagnostic;

use super::*;
use crate::nodes::file_read::tests::{col, temp_dir, text};
use crate::nodes::testing::{collect, config};
use crate::pipeline::BATCH_ROWS;

/// Writes `body` to `<temp>/<dir>/<name>` and returns its path.
pub(super) fn file(dir: &str, name: &str, body: &[u8]) -> PathBuf {
    let path = temp_dir(&format!("text-{dir}")).join(name);
    std::fs::write(&path, body).expect("write");
    path
}

/// `body` gzip-compressed.
pub(super) fn gzip(body: &[u8]) -> Vec<u8> {
    let mut e = GzEncoder::new(Vec::new(), Compression::default());
    e.write_all(body).expect("compress");
    e.finish().expect("finish")
}

/// Builds from JSON.
pub(super) fn build(v: serde_json::Value) -> Result<Box<dyn Node>, Diagnostic> {
    TextFileInput::build(config(v))
}

/// Runs a node built from `v` as a source.
pub(super) async fn run(v: serde_json::Value) -> Result<Vec<RecordBatch>, Diagnostic> {
    collect(build(v).expect("build"), Vec::new()).await
}

/// Runs `v` with every chunk size in `sizes` and checks they all give the
/// same records as the default size; returns those.
async fn same_for_chunks(v: serde_json::Value, sizes: &[usize]) -> Vec<RecordBatch> {
    let whole = run(v.clone()).await.expect("runs");
    for &chunk in sizes {
        let Ok(node) = Reader::new(config(v.clone()), chunk) else {
            panic!("build")
        };
        let out = collect(Box::new(node), Vec::new()).await.expect("runs");
        assert_eq!(out, whole, "chunk {chunk}");
    }
    whole
}

/// Delimited text is the default format, typed like any other text.
#[tokio::test]
async fn reads_delimited_text() {
    let p = file("delim", "a.txt", b"id;when\n1;02/01/2024\n2;\n");
    let out = run(json!({ "file": text(&p), "delimiter": ";", "fields": [
        { "name": "id", "type": "integer" },
        { "name": "when", "type": "date", "format": { "mask": "%d/%m/%Y" } }
    ] }))
    .await
    .expect("runs");
    let b = &out[0];
    assert_eq!(b.schema().field(0).data_type(), &DataType::Int64);
    assert_eq!(col(b, 0), ["1", "2"]);
    assert_eq!(col(b, 1), ["2024-01-02", "null"]);
}

/// Fixed-width records are cut by `width`, values trimmed, short lines
/// leave the missing values null and extra characters are ignored.
#[tokio::test]
async fn reads_fixed_width() {
    let body = "ID NAME    AMT\n 1Ann       10xx\n22Bob    \n\n 3Çé        7\n";
    let p = file("fixed", "f.txt", body.as_bytes());
    let out = run(json!({ "file": text(&p), "format": "fixed", "fields": [
        { "name": "id", "type": "integer", "width": 2 },
        { "name": "name", "width": 8 },
        { "name": "amt", "type": "integer", "width": 4 }
    ] }))
    .await
    .expect("runs");
    let b = &out[0];
    assert_eq!(col(b, 0), ["1", "22", "3"]);
    assert_eq!(col(b, 1), ["Ann", "Bob", "Çé"]);
    assert_eq!(col(b, 2), ["10", "null", "7"]);
}

/// Without a header the first line is a record; Windows line ends work.
#[tokio::test]
async fn fixed_width_without_header() {
    let p = file("nohead", "f.txt", b"ab12\r\ncd34");
    let out = run(
        json!({ "file": text(&p), "format": "fixed", "header": false, "fields": [
        { "name": "k", "width": 2 }, { "name": "n", "type": "integer", "width": 2 }
    ] }),
    )
    .await
    .expect("runs");
    assert_eq!(col(&out[0], 0), ["ab", "cd"]);
    assert_eq!(col(&out[0], 1), ["12", "34"]);
}

/// Other character sets are decoded; a UTF-8 byte order mark is dropped.
#[tokio::test]
async fn character_sets() {
    let p = file("latin", "l.txt", b"name\ncaf\xe9\n");
    let out =
        run(json!({ "file": text(&p), "encoding": "latin1", "fields": [{ "name": "name" }] }))
            .await
            .expect("runs");
    assert_eq!(col(&out[0], 0), ["café"]);
    let p = file("bom", "b.txt", b"\xef\xbb\xbfa\nx\n");
    let out = run(json!({ "file": text(&p), "header": false, "fields": [{ "name": "a" }] }))
        .await
        .expect("runs");
    assert_eq!(col(&out[0], 0), ["a", "x"]);
    let mut utf16 = vec![0xff, 0xfe];
    for u in "n\nñ\n".encode_utf16() {
        utf16.extend(u.to_le_bytes());
    }
    let p = file("utf16", "u.txt", &utf16);
    let out = run(
        json!({ "file": text(&p), "encoding": "UTF-16LE", "format": "fixed",
        "fields": [{ "name": "n", "width": 1 }] }),
    )
    .await
    .expect("runs");
    assert_eq!(col(&out[0], 0), ["ñ"]);
}

/// Gzip files are read as their content, including several members.
#[tokio::test]
async fn gzip_files() {
    let mut body = gzip(b"a\n1\n");
    body.extend(gzip(b"2\n"));
    let p = file("gz", "a.txt.gz", &body);
    let out = run(json!({ "file": text(&p), "compression": "gzip", "fields": [{ "name": "a" }] }))
        .await
        .expect("runs");
    assert_eq!(col(&out[0], 0), ["1", "2"]);
}

/// A `.gz` name is decompressed without `compression`, and only once with
/// it; files in a zip archive are read in turn, `file_name_field` naming
/// each one inside its archive.
#[tokio::test]
async fn compressed_files_by_name() {
    let p = file("gz-name", "a.csv.gz", &gzip(b"a\n1\n2\n"));
    for extra in [json!("none"), json!("gzip")] {
        let out =
            run(json!({ "file": text(&p), "compression": extra, "fields": [{ "name": "a" }] }))
                .await
                .expect("runs");
        assert_eq!(col(&out[0], 0), ["1", "2"], "{extra}");
    }
    let body = crate::nodes::file_read::tests::zip(&[
        ("x.csv", b"a\n1\n"),
        ("y.csv.gz", &gzip(b"a\n2\n")),
    ])
    .await;
    let z = file("zip-in", "in.zip", &body);
    let out =
        run(json!({ "file": text(&z), "file_name_field": "src", "fields": [{ "name": "a" }] }))
            .await
            .expect("runs");
    let rows: Vec<String> = out.iter().flat_map(|b| col(b, 0)).collect();
    let srcs: Vec<String> = out.iter().flat_map(|b| col(b, 1)).collect();
    assert_eq!(rows, ["1", "2"]);
    assert_eq!(
        srcs,
        [
            format!("{}!x.csv", text(&z)),
            format!("{}!y.csv.gz", text(&z))
        ]
    );
    let one = format!("{}!y.csv.gz", text(&z));
    let out = run(json!({ "file": one, "fields": [{ "name": "a" }] }))
        .await
        .expect("runs");
    assert_eq!(col(&out[0], 0), ["2"]);
}

/// Splitting the file anywhere (inside multi-byte characters, gzip
/// blocks, records) gives the same records.
#[tokio::test]
async fn small_chunks_give_the_same_records() {
    let rows: String = (0..50).map(|i| format!("{i:>3}é{:<4}\n", i * 7)).collect();
    let p = file("chunks", "c.txt", rows.as_bytes());
    let fixed = |p: &PathBuf, extra: serde_json::Value| {
        let mut v = json!({ "file": text(p), "format": "fixed", "header": false, "fields": [
            { "name": "i", "type": "integer", "width": 3 },
            { "name": "e", "width": 1 },
            { "name": "n", "type": "integer", "width": 4 }
        ] });
        if let (Some(o), Some(e)) = (v.as_object_mut(), extra.as_object()) {
            o.extend(e.clone());
        }
        v
    };
    let out = same_for_chunks(fixed(&p, json!({})), &[1, 2, 5]).await;
    assert_eq!(col(&out[0], 2)[3], "21");
    let gz = file("chunks-gz", "c.gz", &gzip(rows.as_bytes()));
    let packed = same_for_chunks(fixed(&gz, json!({ "compression": "gzip" })), &[1, 3, 64]).await;
    assert_eq!(packed, out);
    let p = file(
        "chunks-d",
        "d.txt",
        "a,b\n\"x,\ny\",1\nlong é value,22\n,333".as_bytes(),
    );
    let v = json!({ "file": text(&p), "fields": [{ "name": "a" }, { "name": "b", "type": "integer" }] });
    let out = same_for_chunks(v, &[1, 2, 7]).await;
    assert_eq!(col(&out[0], 0), ["x,\ny", "long é value", "null"]);
}

/// A pattern reads every matching file in name order; the file name field
/// tells them apart and record numbers restart per file.
#[tokio::test]
async fn several_files() {
    let dir = temp_dir("text-many");
    std::fs::write(dir.join("b.txt"), "n\n3\n").expect("write");
    std::fs::write(dir.join("a.txt"), "n\n1\n2\n").expect("write");
    std::fs::write(dir.join("skip.csv"), "n\n9\n").expect("write");
    let out = run(
        json!({ "file": text(&dir.join("*.txt")), "file_name_field": "src",
        "fields": [{ "name": "n", "type": "integer" }] }),
    )
    .await
    .expect("runs");
    let n: Vec<String> = out.iter().flat_map(|b| col(b, 0)).collect();
    let src: Vec<String> = out.iter().flat_map(|b| col(b, 1)).collect();
    assert_eq!(n, ["1", "2", "3"]);
    let a = text(&dir.join("a.txt"));
    let b = text(&dir.join("b.txt"));
    assert_eq!(src, [a.clone(), a, b]);
    assert_eq!(out[0].schema().field(1).data_type(), &DataType::Utf8);
}

/// Fixed-width batches split at the batch size; empty files send nothing.
#[tokio::test]
async fn batches_and_empty_files() {
    let body: String = (0..BATCH_ROWS + 5)
        .map(|i| format!("{:>6}\n", i % 999_999))
        .collect();
    let p = file("batches", "b.txt", body.as_bytes());
    let out = run(
        json!({ "file": text(&p), "format": "fixed", "header": false,
        "fields": [{ "name": "n", "type": "integer", "width": 6 }] }),
    )
    .await
    .expect("runs");
    assert_eq!(out.len(), 2);
    assert_eq!(out[1].num_rows(), 5);
    for (name, body) in [("empty", ""), ("head", "a\n")] {
        for format in ["fixed", "delimited"] {
            let p = file(name, "e.txt", body.as_bytes());
            let mut v = json!({ "file": text(&p), "format": format, "fields": [{ "name": "a" }] });
            if format == "fixed" {
                v["fields"][0]["width"] = json!(1);
            }
            assert!(run(v).await.expect("runs").is_empty(), "{name} {format}");
        }
    }
}
