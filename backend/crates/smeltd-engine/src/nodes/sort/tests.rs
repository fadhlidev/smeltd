//! Tests of the `sort` node.

use std::sync::Arc;

use arrow_array::{Array, ArrayRef, Int64Array, RecordBatch, StringArray};
use serde_json::json;

use super::*;
use crate::nodes::testing::{collect, config, io};

/// Batch with an `n` integer field and a `s` text field.
fn batch(n: &[Option<i64>], s: &[&str]) -> RecordBatch {
    let n: ArrayRef = Arc::new(Int64Array::from(n.to_vec()));
    let s: ArrayRef = Arc::new(StringArray::from(s.to_vec()));
    RecordBatch::try_from_iter([("n", n), ("s", s)]).expect("batch")
}

/// Sorts `input` with `cfg` and returns the output batches.
async fn sorted(
    cfg: serde_json::Value,
    input: Vec<RecordBatch>,
) -> Result<Vec<RecordBatch>, Diagnostic> {
    collect(Sort::build(config(cfg))?, input).await
}

/// Column `name` of every output batch, concatenated, as optional integers.
fn ints(out: &[RecordBatch], name: &str) -> Vec<Option<i64>> {
    out.iter()
        .flat_map(|b| {
            let a = b
                .column_by_name(name)
                .expect("field")
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("int64")
                .clone();
            (0..a.len()).map(move |i| a.is_valid(i).then(|| a.value(i)))
        })
        .collect()
}

/// Column `name` of every output batch, concatenated, as text.
fn texts(out: &[RecordBatch], name: &str) -> Vec<String> {
    out.iter()
        .flat_map(|b| {
            let a = b
                .column_by_name(name)
                .expect("field")
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("utf8")
                .clone();
            (0..a.len()).map(move |i| a.value(i).to_owned())
        })
        .collect()
}

/// Records from several batches come out in ascending order, nulls last,
/// with the incoming fields only.
#[tokio::test]
async fn sorts_ascending_across_batches() {
    let first = batch(&[Some(3), None, Some(1)], &["c", "x", "a"]);
    let out = sorted(
        json!({ "fields": [{ "name": "n" }] }),
        vec![first.clone(), batch(&[Some(2)], &["b"])],
    )
    .await
    .expect("sorts");
    assert_eq!(ints(&out, "n"), [Some(1), Some(2), Some(3), None]);
    assert_eq!(texts(&out, "s"), ["a", "b", "c", "x"]);
    // Same fields and types; every field may hold nulls, since a later
    // batch may have them where the first had none.
    let shape = |b: &RecordBatch| -> Vec<(String, arrow_schema::DataType, bool)> {
        b.schema()
            .fields()
            .iter()
            .map(|f| (f.name().clone(), f.data_type().clone(), f.is_nullable()))
            .collect()
    };
    let mut expected = shape(&first);
    for f in &mut expected {
        f.2 = true;
    }
    assert_eq!(shape(&out[0]), expected);
}

/// Descending with nulls first, and a second key breaking ties.
#[tokio::test]
async fn sorts_by_several_keys() {
    let out = sorted(
        json!({ "fields": [
            { "name": "n", "order": "descending", "nulls": "first" },
            { "name": "s", "order": "ascending" }
        ] }),
        vec![batch(
            &[Some(1), Some(2), None, Some(2)],
            &["z", "b", "q", "a"],
        )],
    )
    .await
    .expect("sorts");
    assert_eq!(ints(&out, "n"), [None, Some(2), Some(2), Some(1)]);
    assert_eq!(texts(&out, "s"), ["q", "a", "b", "z"]);
}

/// Equal keys keep their arrival order, also across batches.
#[tokio::test]
async fn keeps_arrival_order_of_equal_keys() {
    let out = sorted(
        json!({ "fields": [{ "name": "n" }] }),
        vec![
            batch(&[Some(1), Some(0), Some(1)], &["1a", "0a", "1b"]),
            batch(&[Some(0), Some(1)], &["0b", "1c"]),
        ],
    )
    .await
    .expect("sorts");
    assert_eq!(texts(&out, "s"), ["0a", "0b", "1a", "1b", "1c"]);
}

/// More records than fit in memory spill to disk and still come out sorted
/// and complete.
#[tokio::test]
async fn spills_when_memory_is_short() {
    let dir = std::env::temp_dir().join(format!("smeltd-sort-{}", std::process::id()));
    std::fs::create_dir_all(&dir).expect("dir");
    let input: Vec<RecordBatch> = (0..40)
        .map(|b| {
            let n: Vec<Option<i64>> = (0..8192)
                .map(|i| Some((i * 7919 + b * 13) % 100_003))
                .collect();
            let s: Vec<String> = n
                .iter()
                .map(|v| format!("{:0>64}", v.unwrap_or(0)))
                .collect();
            let s: Vec<&str> = s.iter().map(String::as_str).collect();
            batch(&n, &s)
        })
        .collect();
    let mut expected: Vec<Option<i64>> = ints(&input, "n");
    expected.sort_unstable();
    let out = sorted(
        json!({ "fields": [{ "name": "n" }], "memory_mb": 4, "temp_folder": dir.to_string_lossy() }),
        input,
    )
    .await
    .expect("sorts");
    assert_eq!(ints(&out, "n"), expected);
    std::fs::remove_dir_all(&dir).ok();
}

/// A batch too big for the memory limit even to spill fails the node
/// with advice to raise it, instead of growing past the limit.
#[tokio::test]
async fn fails_when_memory_is_too_small() {
    let n: Vec<Option<i64>> = (0..20_000).map(|i| Some(20_000 - i)).collect();
    let s: Vec<String> = (0..20_000).map(|i| format!("{i:0>200}")).collect();
    let s: Vec<&str> = s.iter().map(String::as_str).collect();
    let e = sorted(
        json!({ "fields": [{ "name": "s" }], "memory_mb": 1 }),
        vec![batch(&n, &s)],
    )
    .await
    .expect_err("out of memory");
    assert!(e.summary.contains("out of memory"), "{}", e.summary);
}

/// No input, no output.
#[tokio::test]
async fn ends_without_input() {
    let out = sorted(json!({ "fields": [{ "name": "n" }] }), Vec::new())
        .await
        .expect("runs");
    assert!(out.is_empty());
}

/// A key naming no field fails at that key, with a suggestion.
#[tokio::test]
async fn missing_field_fails() {
    let d = sorted(
        json!({ "fields": [{ "name": "n" }, { "name": "ss" }] }),
        vec![batch(&[Some(1)], &["a"])],
    )
    .await
    .expect_err("no field ss");
    assert_eq!(
        d.summary,
        "The records have no field \"ss\". Did you mean \"s\"?"
    );
    assert_eq!(
        d.location.path.map(|p| p.to_string()).as_deref(),
        Some("fields[1].name")
    );
}

/// Records whose fields change midway fail the node.
#[tokio::test]
async fn changing_fields_fail() {
    let other: ArrayRef = Arc::new(Int64Array::from(vec![1]));
    let other = RecordBatch::try_from_iter([("n", other)]).expect("batch");
    let d = sorted(
        json!({ "fields": [{ "name": "n" }] }),
        vec![batch(&[Some(1)], &["a"]), other],
    )
    .await
    .expect_err("fields changed");
    assert!(d.summary.contains("changed fields midway"), "{}", d.summary);
}

/// Bad configs are refused at build time, at the right key.
#[test]
fn refuses_bad_configs() {
    let cases = [
        (json!({ "fields": [] }), "fields"),
        (
            json!({ "fields": [{ "name": "a" }, { "name": "a", "order": "descending" }] }),
            "fields[1].name",
        ),
        (
            json!({ "fields": [{ "name": "a" }], "memory_mb": 0 }),
            "memory_mb",
        ),
    ];
    for (cfg, at) in cases {
        let Err(d) = Sort::build(config(cfg)) else {
            panic!("{at} accepted");
        };
        assert_eq!(d.location.path.map(|p| p.to_string()).as_deref(), Some(at));
    }
}

/// A spill folder that doesn't exist fails instead of being created.
#[tokio::test]
async fn missing_temp_folder_fails() {
    let dir = std::env::temp_dir().join("smeltd-sort-no-such-folder");
    let d = sorted(
        json!({ "fields": [{ "name": "n" }], "temp_folder": dir.to_string_lossy() }),
        vec![batch(&[Some(1)], &["a"])],
    )
    .await
    .expect_err("no folder");
    assert!(d.summary.contains("Can't find the folder"), "{}", d.summary);
    assert!(!dir.exists());
}

/// Stops once nobody downstream listens.
#[tokio::test]
async fn stops_when_downstream_is_gone() {
    let node = Sort::build(config(json!({ "fields": [{ "name": "n" }] }))).expect("build");
    let (tx, rx) = async_channel::bounded(4);
    let big: Vec<Option<i64>> = (0..20_000).map(Some).collect();
    let s: Vec<&str> = vec!["x"; 20_000];
    tx.send(batch(&big, &s)).await.expect("send");
    drop(tx);
    let (io, out) = io(Some(rx));
    drop(out);
    node.run(io).await.expect("ends quietly");
}
