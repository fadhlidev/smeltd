//! Tests of the unique rows nodes.

use std::sync::Arc;

use arrow_array::{Array, ArrayRef, Int64Array, RecordBatch, StringArray};
use serde_json::json;
use smeltd_spec::Movement;

use super::*;
use crate::nodes::testing::{collect, config, io};
use crate::pipeline::{ERROR_CODE, Output};

/// Batch with an integer `n` and a text `s`.
pub(super) fn batch(n: &[Option<i64>], s: &[&str]) -> RecordBatch {
    let n: ArrayRef = Arc::new(Int64Array::from(n.to_vec()));
    let s: ArrayRef = Arc::new(StringArray::from(s.to_vec()));
    RecordBatch::try_from_iter([("n", n), ("s", s)]).expect("batch")
}

/// Column `name` of every batch, concatenated, as optional integers.
pub(super) fn ints(out: &[RecordBatch], name: &str) -> Vec<Option<i64>> {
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

/// Column `name` of every batch, concatenated, as text.
pub(super) fn texts(out: &[RecordBatch], name: &str) -> Vec<String> {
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

/// Runs `unique_rows_sorted` with `cfg` over `input`.
async fn sorted(cfg: serde_json::Value, input: Vec<RecordBatch>) -> Vec<RecordBatch> {
    let node = UniqueRowsSorted::build(config(cfg)).expect("builds");
    collect(node, input).await.expect("runs")
}

/// Runs `node` over `input` with an error link; returns (kept, rejected).
pub(super) async fn with_errors(
    node: Box<dyn Node>,
    input: Vec<RecordBatch>,
) -> (Vec<RecordBatch>, Vec<RecordBatch>) {
    let (tx, rx) = async_channel::bounded(input.len().max(1));
    for b in input {
        tx.try_send(b).expect("fits");
    }
    drop(tx);
    let (mut nio, out) = io(Some(rx));
    drop(out);
    let mut output = Output::new(Movement::Copy, Arc::default());
    let (ok_tx, ok_rx) = async_channel::bounded(64);
    let (err_tx, err_rx) = async_channel::bounded(64);
    output.connect(None, ok_tx);
    output.connect_error(vec![err_tx]);
    nio.output = output;
    node.run(nio).await.expect("runs");
    let drain = |rx: async_channel::Receiver<RecordBatch>| {
        let mut v = Vec::new();
        while let Ok(b) = rx.try_recv() {
            v.push(b);
        }
        v
    };
    (drain(ok_rx), drain(err_rx))
}

/// Runs of equal keys keep their first record, also across batches; nulls
/// equal nulls; a key seen again later (unsorted) is kept again.
#[tokio::test]
async fn keeps_first_of_each_run() {
    let out = sorted(
        json!({ "fields": ["n"] }),
        vec![
            batch(&[Some(1), Some(1), Some(2)], &["a", "b", "c"]),
            batch(&[Some(2), None, None, Some(1)], &["d", "e", "f", "g"]),
        ],
    )
    .await;
    assert_eq!(ints(&out, "n"), [Some(1), Some(2), None, Some(1)]);
    assert_eq!(texts(&out, "s"), ["a", "c", "e", "g"]);
}

/// Without `fields` every field is the key; a batch with no duplicate
/// passes through as is.
#[tokio::test]
async fn every_field_by_default() {
    let input = batch(&[Some(1), Some(1)], &["a", "b"]);
    let out = sorted(json!({}), vec![input.clone()]).await;
    assert!(Arc::ptr_eq(out[0].column(0), input.column(0)));
    let out = sorted(json!({}), vec![batch(&[Some(1), Some(1)], &["a", "a"])]).await;
    assert_eq!(texts(&out, "s"), ["a"]);
}

/// A batch made only of duplicates sends nothing; empty batches are skipped.
#[tokio::test]
async fn all_duplicate_batch() {
    let out = sorted(
        json!({ "fields": ["n"] }),
        vec![
            batch(&[Some(7)], &["a"]),
            batch(&[], &[]),
            batch(&[Some(7), Some(7)], &["b", "c"]),
        ],
    )
    .await;
    assert_eq!(out.len(), 1);
    assert_eq!(texts(&out, "s"), ["a"]);
}

/// `count_field` counts each run, including duplicates in later batches.
#[tokio::test]
async fn counts_runs_across_batches() {
    let out = sorted(
        json!({ "fields": ["n"], "count_field": "times" }),
        vec![
            batch(&[Some(1), Some(1), Some(2)], &["a", "b", "c"]),
            batch(&[Some(2), Some(2)], &["d", "e"]),
            batch(&[Some(2), Some(3)], &["f", "g"]),
        ],
    )
    .await;
    assert_eq!(ints(&out, "n"), [Some(1), Some(2), Some(3)]);
    assert_eq!(ints(&out, "times"), [Some(2), Some(4), Some(1)]);
    assert_eq!(texts(&out, "s"), ["a", "c", "g"]);
}

/// A key type change resets the comparison; the held record goes out on
/// its own with its count.
#[tokio::test]
async fn type_change_resets() {
    let s: ArrayRef = Arc::new(StringArray::from(vec!["1", "1"]));
    let other = RecordBatch::try_from_iter([("n", s)]).expect("batch");
    let out = sorted(
        json!({ "fields": ["n"], "count_field": "c" }),
        vec![batch(&[Some(1)], &["a"]), other],
    )
    .await;
    assert_eq!(out.len(), 2);
    assert_eq!(ints(&out[..1], "c"), [Some(1)]);
    assert_eq!(ints(&out[1..], "c"), [Some(2)]);
}

/// `reject_duplicates` sends duplicates to the error link, coded.
#[tokio::test]
async fn rejects_duplicates() {
    let node = UniqueRowsSorted::build(config(
        json!({ "fields": ["n"], "reject_duplicates": true }),
    ))
    .expect("builds");
    let (ok, bad) = with_errors(
        node,
        vec![
            batch(&[Some(1), Some(1)], &["a", "b"]),
            batch(&[Some(1), Some(2)], &["c", "d"]),
        ],
    )
    .await;
    assert_eq!(texts(&ok, "s"), ["a", "d"]);
    assert_eq!(texts(&bad, "s"), ["b", "c"]);
    assert_eq!(texts(&bad, ERROR_CODE), [DUPLICATE, DUPLICATE]);
}

/// Duplicates without an error link fail the node when asked to reject.
#[tokio::test]
async fn reject_without_link_fails() {
    let node =
        UniqueRowsSorted::build(config(json!({ "reject_duplicates": true }))).expect("builds");
    let d = collect(node, vec![batch(&[Some(1), Some(1)], &["a", "a"])])
        .await
        .expect_err("fails");
    assert!(!d.summary.is_empty());
}

/// Config errors: empty or repeated keys, blank count field, a count field
/// clashing with an incoming one, a missing key field.
#[tokio::test]
async fn config_errors() {
    let err = |c| UniqueRowsSorted::build(config(c)).err().expect("error");
    assert_eq!(
        err(json!({ "fields": [] }))
            .location
            .path
            .map(|p| p.to_string())
            .as_deref(),
        Some("fields")
    );
    assert_eq!(
        err(json!({ "fields": ["n", "n"] }))
            .location
            .path
            .map(|p| p.to_string())
            .as_deref(),
        Some("fields[1]")
    );
    assert_eq!(
        err(json!({ "count_field": " " }))
            .location
            .path
            .map(|p| p.to_string())
            .as_deref(),
        Some("count_field")
    );
    let node = UniqueRowsSorted::build(config(json!({ "count_field": "s" }))).expect("builds");
    let d = collect(node, vec![batch(&[Some(1)], &["a"])])
        .await
        .expect_err("clash");
    assert_eq!(
        d.location.path.map(|p| p.to_string()).as_deref(),
        Some("count_field")
    );
    let node = UniqueRowsSorted::build(config(json!({ "fields": ["nn"] }))).expect("builds");
    let d = collect(node, vec![batch(&[Some(1)], &["a"])])
        .await
        .expect_err("missing");
    assert!(d.summary.contains("Did you mean \"n\""), "{}", d.summary);
}

/// Runs `unique_rows_hash` with `cfg` over `input`.
async fn hashed(cfg: serde_json::Value, input: Vec<RecordBatch>) -> Vec<RecordBatch> {
    let node = UniqueRowsHash::build(config(cfg)).expect("builds");
    collect(node, input).await.expect("runs")
}

/// The first record of each key is kept in any order, across batches;
/// nulls equal nulls; all-new batches pass as is, all-duplicate ones send
/// nothing.
#[tokio::test]
async fn hash_keeps_first_of_each_key() {
    let first = batch(&[Some(1), Some(2), None], &["a", "b", "c"]);
    let out = hashed(
        json!({ "fields": ["n"] }),
        vec![
            first.clone(),
            batch(&[Some(2), None], &["d", "e"]),
            batch(&[Some(3), Some(1), Some(3)], &["f", "g", "h"]),
        ],
    )
    .await;
    assert_eq!(out.len(), 2);
    assert!(Arc::ptr_eq(out[0].column(0), first.column(0)));
    assert_eq!(ints(&out, "n"), [Some(1), Some(2), None, Some(3)]);
    assert_eq!(texts(&out, "s"), ["a", "b", "c", "f"]);
}

/// Every field is the key by default; many distinct keys all stay.
#[tokio::test]
async fn hash_every_field_and_many_keys() {
    let out = hashed(json!({}), vec![batch(&[Some(1), Some(1)], &["a", "a"])]).await;
    assert_eq!(texts(&out, "s"), ["a"]);
    let n: Vec<Option<i64>> = (0..5000).map(|i| Some(i % 1000)).collect();
    let s = vec!["x"; 5000];
    let out = hashed(json!({ "fields": ["n"] }), vec![batch(&n, &s)]).await;
    assert_eq!(ints(&out, "n"), (0..1000).map(Some).collect::<Vec<_>>());
}

/// A key type change forgets earlier keys: they can't match.
#[tokio::test]
async fn hash_type_change_resets() {
    let s: ArrayRef = Arc::new(StringArray::from(vec!["1", "1"]));
    let other = RecordBatch::try_from_iter([("n", s)]).expect("batch");
    let out = hashed(
        json!({ "fields": ["n"] }),
        vec![batch(&[Some(1)], &["a"]), other],
    )
    .await;
    assert_eq!(out.iter().map(RecordBatch::num_rows).sum::<usize>(), 2);
}

/// `reject_duplicates` sends repeats to the error link, coded.
#[tokio::test]
async fn hash_rejects_duplicates() {
    let node = UniqueRowsHash::build(config(
        json!({ "fields": ["n"], "reject_duplicates": true }),
    ))
    .expect("builds");
    let (ok, bad) = with_errors(
        node,
        vec![
            batch(&[Some(1), Some(2)], &["a", "b"]),
            batch(&[Some(2), Some(1), Some(3)], &["c", "d", "e"]),
        ],
    )
    .await;
    assert_eq!(texts(&ok, "s"), ["a", "b", "e"]);
    assert_eq!(texts(&bad, "s"), ["c", "d"]);
    assert_eq!(texts(&bad, ERROR_CODE), [DUPLICATE, DUPLICATE]);
}

/// Config errors and a missing key field.
#[tokio::test]
async fn hash_config_errors() {
    let d = UniqueRowsHash::build(config(json!({ "fields": [] })))
        .err()
        .expect("empty");
    assert_eq!(
        d.location.path.map(|p| p.to_string()).as_deref(),
        Some("fields")
    );
    let node = UniqueRowsHash::build(config(json!({ "fields": ["nn"] }))).expect("builds");
    let d = collect(node, vec![batch(&[Some(1)], &["a"])])
        .await
        .expect_err("missing");
    assert!(d.summary.contains("Did you mean \"n\""), "{}", d.summary);
}
