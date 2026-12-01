//! Tests of `add_a_checksum`.

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{
    ArrayRef, BinaryViewArray, BooleanArray, Date32Array, Int64Array, LargeStringArray, ListArray,
    RecordBatch, StringArray,
};
use serde_json::json;
use smeltd_core::Diagnostic;

use super::*;
use crate::nodes::testing::{collect, config, io};

/// Builds from JSON.
fn build(v: serde_json::Value) -> Result<Box<dyn Node>, Diagnostic> {
    AddAChecksum::build(config(v))
}

/// `s` (text), `n` (int), `d` (date), `b` (bool), `x` (binary view),
/// `l` (large text).
fn batch() -> RecordBatch {
    let s: ArrayRef = Arc::new(StringArray::from(vec![Some("abc"), None, Some("é")]));
    let n: ArrayRef = Arc::new(Int64Array::from(vec![Some(42), Some(-1), None]));
    let d: ArrayRef = Arc::new(Date32Array::from(vec![0, 1, 2]));
    let b: ArrayRef = Arc::new(BooleanArray::from(vec![Some(true), Some(false), None]));
    let x: ArrayRef = Arc::new(BinaryViewArray::from(vec![
        Some(b"ab".as_ref()),
        None,
        Some(b"\xff"),
    ]));
    let l: ArrayRef = Arc::new(LargeStringArray::from(vec![Some("abc"), Some(""), None]));
    RecordBatch::try_from_iter([("s", s), ("n", n), ("d", d), ("b", b), ("x", x), ("l", l)])
        .expect("batch")
}

/// Runs `config` over [`batch`].
async fn run(config: serde_json::Value) -> Result<RecordBatch, Diagnostic> {
    let node = build(config)?;
    Ok(collect(node, vec![batch()]).await?.remove(0))
}

/// Text column `name` of `b`.
fn text(b: &RecordBatch, name: &str) -> Vec<Option<String>> {
    b.column_by_name(name)
        .expect("column")
        .as_string::<i32>()
        .iter()
        .map(|v| v.map(str::to_owned))
        .collect()
}

/// sha256 of `s`, as lowercase hex.
fn sha256(s: &[u8]) -> String {
    hex::encode(<sha2::Sha256 as sha2::Digest>::digest(s))
}

/// sha256 by default; text kept as is, null as empty.
#[tokio::test]
async fn sha256_of_one_field() {
    let b = run(json!({ "target": "h", "fields": ["s"] }))
        .await
        .expect("run");
    assert_eq!(b.num_columns(), 7);
    assert_eq!(b.schema().field(6).data_type(), &DataType::Utf8);
    assert_eq!(
        text(&b, "h"),
        [
            Some(sha256(b"abc")),
            Some(sha256(b"")),
            Some(sha256("é".as_bytes()))
        ]
    );
}

/// Other types are written as text, binary is taken as is, and the values
/// are joined with nothing between; a field may repeat.
#[tokio::test]
async fn joins_typed_values() {
    let b = run(json!({ "target": "h", "fields": ["n", "d", "b", "x", "n"], "algorithm": "md5" }))
        .await
        .expect("run");
    let md5 = |s: &[u8]| hex::encode(<md5::Md5 as sha2::Digest>::digest(s));
    assert_eq!(
        text(&b, "h"),
        [
            Some(md5(b"421970-01-01trueab42")),
            Some(md5(b"-11970-01-02false-1")),
            Some(md5(b"1970-01-03\xff")),
        ]
    );
}

/// No fields means every incoming field, in order.
#[tokio::test]
async fn every_field_by_default() {
    let all = run(json!({ "target": "h", "algorithm": "sha1" }))
        .await
        .expect("run");
    let listed = run(json!({ "target": "h", "algorithm": "sha1",
        "fields": ["s", "n", "d", "b", "x", "l"] }))
    .await
    .expect("run");
    assert_eq!(text(&all, "h"), text(&listed, "h"));
    let sha1 = |s: &[u8]| hex::encode(<sha1::Sha1 as sha2::Digest>::digest(s));
    assert_eq!(text(&all, "h")[0], Some(sha1(b"abc421970-01-01trueababc")));
}

/// crc32 and adler32 give whole numbers.
#[tokio::test]
async fn numeric_checksums() {
    for (alg, abc) in [("crc32", 891_568_578), ("adler32", 38_600_999)] {
        let b = run(json!({ "target": "h", "fields": ["l"], "algorithm": alg }))
            .await
            .expect("run");
        let c = b.column_by_name("h").expect("column");
        assert_eq!(c.data_type(), &DataType::Int64, "{alg}");
        let v = c.as_primitive::<Int64Type>();
        assert_eq!(v.value(0), abc, "{alg}");
        assert_eq!(v.null_count(), 0, "{alg}");
        assert_eq!(v.value(1), v.value(2), "{alg}: empty and null agree");
    }
}

/// Field mistakes show up with the first records.
#[tokio::test]
async fn field_mistakes() {
    let path = |d: Diagnostic| d.location.path.map(|p| p.to_string()).unwrap_or_default();
    let d = run(json!({ "target": "h", "fields": ["s", "nope"] }))
        .await
        .expect_err("fails");
    assert_eq!(path(d), "fields[1]");
    let d = run(json!({ "target": "s" })).await.expect_err("fails");
    assert_eq!(path(d), "target");

    let list: ArrayRef = Arc::new(ListArray::from_iter_primitive::<Int64Type, _, _>(vec![
        Some(vec![Some(1)]),
    ]));
    let batch = RecordBatch::try_from_iter([("l", list)]).expect("batch");
    for cfg in [
        json!({ "target": "h", "fields": ["l"] }),
        json!({ "target": "h" }),
    ] {
        let node = build(cfg).expect("build");
        let d = collect(node, vec![batch.clone()]).await.expect_err("fails");
        assert!(d.summary.contains("no text form"), "{}", d.summary);
        assert!(path(d).starts_with("fields"));
    }
}

/// Config mistakes are caught before any record is read.
#[test]
fn config_mistakes() {
    let path = |v: serde_json::Value| {
        let d = build(v).err().expect("invalid");
        d.location.path.map(|p| p.to_string()).unwrap_or_default()
    };
    assert_eq!(path(json!({ "target": " " })), "target");
    assert_eq!(
        path(json!({ "target": "h", "fields": ["s", " "] })),
        "fields[1]"
    );
    let bad: Result<AddAChecksumConfig, _> =
        serde_json::from_value(json!({ "target": "h", "algorithm": "sha512" }));
    assert!(bad.is_err());
    let bad: Result<AddAChecksumConfig, _> =
        serde_json::from_value(json!({ "target": "h", "extra": 1 }));
    assert!(bad.is_err());
}

/// An empty batch gets an empty checksum column.
#[tokio::test]
async fn empty_batch() {
    let node = build(json!({ "target": "h" })).expect("build");
    let out = collect(node, vec![batch().slice(0, 0)]).await.expect("run");
    assert_eq!(out[0].num_rows(), 0);
    assert_eq!(out[0].num_columns(), 7);
}

/// Downstream that stops listening ends the node quietly.
#[tokio::test]
async fn stops_when_downstream_closes() {
    let node = build(json!({ "target": "h" })).expect("build");
    let (tx, rx) = async_channel::bounded(2);
    tx.try_send(batch()).expect("fits");
    tx.try_send(batch()).expect("fits");
    drop(tx);
    let (io, out) = io(Some(rx));
    drop(out);
    node.run(io).await.expect("quiet end");
}

/// Later batches reuse the plan; new incoming fields get a new one.
#[tokio::test]
async fn replans_only_when_fields_change() {
    let node = build(json!({ "target": "h", "fields": ["s", "n"] })).expect("build");
    crate::nodes::testing::replans(node, batch()).await;
}
