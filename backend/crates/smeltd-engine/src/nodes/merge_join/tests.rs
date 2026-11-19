//! Tests of the `merge_join` node.

use std::sync::Arc;

use arrow_array::{Array, ArrayRef, Int64Array, RecordBatch, StringArray};
use arrow_schema::DataType;
use serde_json::json;

use super::*;
use crate::nodes::testing::config;
use crate::pipeline::run_detached_info;

/// Batch with an integer key `id` and a text field named `text`.
fn batch(id: &[Option<i64>], text: &str, values: &[&str]) -> RecordBatch {
    let id: ArrayRef = Arc::new(Int64Array::from(id.to_vec()));
    let v: ArrayRef = Arc::new(StringArray::from(values.to_vec()));
    RecordBatch::try_from_iter([("id", id), (text, v)]).expect("batch")
}

/// Joins `left` and `right` with `cfg`.
async fn joined(
    cfg: serde_json::Value,
    left: Vec<RecordBatch>,
    right: Vec<RecordBatch>,
) -> Result<Vec<RecordBatch>, Diagnostic> {
    let node = MergeJoin::build(config(cfg))?;
    let info = vec![(LEFT, left), (RIGHT, right)];
    Ok(run_detached_info(node, None, info, &[]).await?.batches)
}

/// Each output record as `field=value` pairs joined by `,` (`-` for null).
fn rows(out: &[RecordBatch]) -> Vec<String> {
    let mut all = Vec::new();
    for b in out {
        let cols: Vec<(String, StringArray)> = b
            .schema()
            .fields()
            .iter()
            .zip(b.columns())
            .map(|(f, c)| {
                let c = arrow_cast::cast(c, &DataType::Utf8).expect("text");
                let c = c
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .expect("utf8")
                    .clone();
                (f.name().clone(), c)
            })
            .collect();
        for i in 0..b.num_rows() {
            let row: Vec<String> = cols
                .iter()
                .map(|(n, c)| format!("{n}={}", if c.is_valid(i) { c.value(i) } else { "-" }))
                .collect();
            all.push(row.join(","));
        }
    }
    all
}

/// Orders on the left, customers on the right (key `id` both sides).
fn sides() -> (Vec<RecordBatch>, Vec<RecordBatch>) {
    let left = vec![
        batch(&[Some(1), Some(2)], "o", &["o1", "o2"]),
        batch(&[Some(2), Some(4), None], "o", &["o3", "o4", "o5"]),
    ];
    let right = vec![
        batch(&[Some(1)], "c", &["ann"]),
        batch(&[Some(2), Some(3), None], "c", &["bob", "cy", "nul"]),
    ];
    (left, right)
}

/// Base config with `join` and a prefix keeping the two `id`s apart.
fn cfg(join: &str) -> serde_json::Value {
    json!({ "left_keys": ["id"], "right_keys": ["id"], "join": join, "right_prefix": "r_" })
}

/// Inner join: every pair of matching records, duplicates multiplied
/// across batches; null keys match nothing.
#[tokio::test]
async fn inner_joins_matches() {
    let (l, r) = sides();
    let out = joined(cfg("inner"), l, r).await.expect("joins");
    assert_eq!(
        rows(&out),
        [
            "id=1,o=o1,r_id=1,r_c=ann",
            "id=2,o=o2,r_id=2,r_c=bob",
            "id=2,o=o3,r_id=2,r_c=bob",
        ]
    );
}

/// Outer joins keep the unmatched records of their side.
#[tokio::test]
async fn outer_joins_keep_unmatched() {
    let (l, r) = sides();
    let mut out = rows(&joined(cfg("left"), l, r).await.expect("left"));
    out.sort();
    assert_eq!(out.len(), 5);
    assert!(
        out.contains(&"id=4,o=o4,r_id=-,r_c=-".to_owned()),
        "{out:?}"
    );
    assert!(
        out.contains(&"id=-,o=o5,r_id=-,r_c=-".to_owned()),
        "{out:?}"
    );
    let (l, r) = sides();
    let out = rows(&joined(cfg("right"), l, r).await.expect("right"));
    assert_eq!(out.len(), 5);
    assert!(
        out.contains(&"id=-,o=-,r_id=3,r_c=cy".to_owned()),
        "{out:?}"
    );
    let (l, r) = sides();
    let out = rows(&joined(cfg("full"), l, r).await.expect("full"));
    assert_eq!(out.len(), 7, "{out:?}");
}

/// Keys of several fields, with different names on each side and no
/// prefix needed.
#[tokio::test]
async fn several_keys() {
    let l = batch(&[Some(1), Some(1)], "a", &["x", "y"]);
    let r: ArrayRef = Arc::new(Int64Array::from(vec![1, 1]));
    let v: ArrayRef = Arc::new(StringArray::from(vec!["y", "z"]));
    let r = RecordBatch::try_from_iter([("k", r), ("b", v)]).expect("batch");
    let c = json!({ "left_keys": ["id", "a"], "right_keys": ["k", "b"] });
    let out = joined(c, vec![l], vec![r]).await.expect("joins");
    assert_eq!(rows(&out), ["id=1,a=y,k=1,b=y"]);
}

/// A side with no records: outer joins send the other side as it is,
/// inner joins nothing.
#[tokio::test]
async fn one_side_empty() {
    let (l, r) = sides();
    let out = joined(cfg("inner"), l.clone(), vec![])
        .await
        .expect("inner");
    assert!(out.is_empty());
    let out = joined(cfg("left"), l, vec![]).await.expect("left");
    assert_eq!(rows(&out).len(), 5);
    let out = joined(cfg("right"), vec![], r).await.expect("right");
    assert_eq!(rows(&out)[0], "r_id=1,r_c=ann");
    let out = joined(cfg("full"), vec![], vec![]).await.expect("none");
    assert!(out.is_empty());
}

/// An input out of key order fails the join instead of missing matches.
#[tokio::test]
async fn unsorted_input_fails() {
    let l = vec![
        batch(&[Some(2)], "o", &["a"]),
        batch(&[Some(1)], "o", &["b"]),
    ];
    let r = vec![batch(&[Some(1), Some(2)], "c", &["x", "y"])];
    let e = joined(cfg("inner"), l, r).await.expect_err("unsorted");
    assert!(
        e.summary.contains("left input is not sorted"),
        "{}",
        e.summary
    );
    let l = vec![batch(&[Some(1)], "o", &["a"])];
    let r = vec![batch(&[None, Some(1)], "c", &["x", "y"])];
    let e = joined(cfg("inner"), l, r).await.expect_err("nulls first");
    assert!(
        e.summary.contains("right input is not sorted"),
        "{}",
        e.summary
    );
}

/// Field problems found against the first records, at their paths.
#[tokio::test]
async fn field_errors() {
    let path = |e: Diagnostic| e.location.path.map(|p| p.to_string());
    let (l, r) = sides();
    let c = json!({ "left_keys": ["id"], "right_keys": ["id"] });
    let e = joined(c, l, r).await.expect_err("clash");
    assert!(
        e.summary.contains("Both inputs have a field \"id\""),
        "{}",
        e.summary
    );
    let (l, r) = sides();
    let c = json!({ "left_keys": ["idd"], "right_keys": ["id"], "right_prefix": "r_" });
    let e = joined(c, l, r).await.expect_err("left key");
    assert_eq!(path(e).as_deref(), Some("left_keys[0]"));
    let (l, r) = sides();
    let c = json!({ "left_keys": ["o"], "right_keys": ["id"], "right_prefix": "r_" });
    let e = joined(c, l, r).await.expect_err("types");
    assert!(e.summary.contains("different types"), "{}", e.summary);
    assert_eq!(path(e).as_deref(), Some("right_keys[0]"));
}

/// Config mistakes are caught at build time.
#[test]
fn config_errors() {
    let path = |c: serde_json::Value| {
        MergeJoin::build(config(c))
            .err()
            .expect("bad config")
            .location
            .path
            .map(|p| p.to_string())
    };
    assert_eq!(
        path(json!({ "left_keys": [], "right_keys": [] })).as_deref(),
        Some("left_keys")
    );
    assert_eq!(
        path(json!({ "left_keys": ["a"], "right_keys": ["a", "b"] })).as_deref(),
        Some("right_keys")
    );
    assert_eq!(
        path(json!({ "left_keys": ["a"], "right_keys": ["a"], "memory_mb": 0 })).as_deref(),
        Some("memory_mb")
    );
}
