//! Tests of `replace_in_string`.

use std::sync::Arc;

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray, StringViewArray};
use arrow_cast::display::{ArrayFormatter, FormatOptions};
use serde_json::json;
use smeltd_core::Diagnostic;

use super::*;
use crate::nodes::testing::{collect, config, io};

/// Builds from JSON.
fn build(v: serde_json::Value) -> Result<Box<dyn Node>, Diagnostic> {
    ReplaceInString::build(config(v))
}

/// `(path, summary)` of a build error.
fn problem(v: serde_json::Value) -> (String, String) {
    let d = build(v).err().expect("invalid");
    let p = d.location.path.map(|p| p.to_string()).unwrap_or_default();
    (p, d.summary)
}

/// `s` (text), `n` (int), `v` (text view).
fn batch() -> RecordBatch {
    let s: ArrayRef = Arc::new(StringArray::from(vec![
        Some("cat Cat concat cat"),
        None,
        Some("a.b $5"),
    ]));
    let n: ArrayRef = Arc::new(Int64Array::from(vec![1, 2, 3]));
    let v: ArrayRef = Arc::new(StringViewArray::from(vec![Some("x-1"), Some("y-22"), None]));
    RecordBatch::try_from_iter([("s", s), ("n", n), ("v", v)]).expect("batch")
}

/// Column `name` of `b` as text.
fn col(b: &RecordBatch, name: &str) -> Vec<String> {
    let c = b.column_by_name(name).expect("column");
    let opts = FormatOptions::default().with_null("null");
    let f = ArrayFormatter::try_new(c.as_ref(), &opts).expect("formatter");
    (0..b.num_rows()).map(|r| f.value(r).to_string()).collect()
}

/// Runs `fields` over [`batch`].
async fn run(fields: serde_json::Value) -> RecordBatch {
    let node = build(json!({ "fields": fields })).expect("build");
    collect(node, vec![batch()]).await.expect("run").remove(0)
}

/// Plain search text is matched as is, everywhere, case kept.
#[tokio::test]
async fn replaces_plain_text() {
    let b = run(json!([
        { "field": "s", "rules": [{ "search": "cat", "with": "dog" }, { "search": ".", "with": "!" }] }
    ]))
    .await;
    assert_eq!(col(&b, "s"), ["dog Cat condog dog", "null", "a!b $5"]);
    assert_eq!(col(&b, "n"), ["1", "2", "3"]);
}

/// `whole_word` and `ignore_case` work on plain text too; `$` in `with`
/// stays literal.
#[tokio::test]
async fn whole_words_and_any_case() {
    let b = run(json!([
        { "field": "s", "rules": [
            { "search": "cat", "with": "$1", "whole_word": true, "ignore_case": true },
            { "search": "$5", "with": "five" }
        ] }
    ]))
    .await;
    assert_eq!(col(&b, "s"), ["$1 $1 concat $1", "null", "a.b five"]);
}

/// Regular expressions with groups; empty `with` removes; new field via `out`.
#[tokio::test]
async fn regex_rules_and_out() {
    let b = run(json!([
        { "field": "v", "out": "w", "rules": [{ "search": "([a-z])-(\\d+)", "with": "$2:$1", "regex": true }] },
        { "field": "s", "rules": [{ "search": "\\s+", "regex": true }] }
    ]))
    .await;
    assert_eq!(col(&b, "w"), ["1:x", "22:y", "null"]);
    assert_eq!(col(&b, "v"), ["x-1", "y-22", "null"]);
    assert_eq!(col(&b, "s"), ["catCatconcatcat", "null", "a.b$5"]);
}

/// Mistakes in the incoming fields point at the entry.
#[tokio::test]
async fn field_mistakes() {
    let rules = json!([{ "search": "a" }]);
    let at = |fields: serde_json::Value| async move {
        let node = build(json!({ "fields": fields })).expect("build");
        let d = collect(node, vec![batch()]).await.expect_err("fails");
        (
            d.location.path.map(|p| p.to_string()).unwrap_or_default(),
            d.summary,
        )
    };
    let (p, s) = at(json!([{ "field": "x", "rules": rules }])).await;
    assert_eq!(p, "fields[0].field");
    assert!(s.contains("no field"), "{s}");
    let (p, s) = at(json!([{ "field": "n", "rules": rules }])).await;
    assert_eq!(p, "fields[0].field");
    assert!(s.contains("is not text"), "{s}");
    let (p, _) = at(json!([{ "field": "s", "out": "n", "rules": rules }])).await;
    assert_eq!(p, "fields[0].out");
}

/// Config mistakes are caught before any record is read.
#[test]
fn config_mistakes() {
    assert_eq!(problem(json!({ "fields": [] })).0, "fields");
    let one = |f: serde_json::Value| problem(json!({ "fields": [f] })).0;
    assert_eq!(one(json!({ "field": "s", "rules": [] })), "fields[0].rules");
    assert_eq!(
        one(json!({ "field": "", "rules": [{ "search": "a" }] })),
        "fields[0].field"
    );
    assert_eq!(
        one(json!({ "field": "s", "rules": [{ "search": "" }] })),
        "fields[0].rules[0].search"
    );
    let (p, s) = problem(json!({ "fields": [
        { "field": "s", "rules": [{ "search": "a" }, { "search": "(", "regex": true }] }
    ] }));
    assert_eq!(p, "fields[0].rules[1].search");
    assert!(s.contains("pattern"), "{s}");
    assert_eq!(
        one(
            json!({ "field": "s", "rules": [{ "search": "a", "with": "\\1", "ignore_case": true }] })
        ),
        "fields[0].rules[0].with"
    );
    let (p, s) = problem(json!({ "fields": [
        { "field": "s", "rules": [{ "search": "a" }] },
        { "field": "s", "rules": [{ "search": "b" }] }
    ] }));
    assert_eq!(p, "fields[1].field");
    assert!(s.contains("twice"), "{s}");
}

/// Downstream that stops listening ends the node quietly.
#[tokio::test]
async fn stops_when_downstream_closes() {
    let node = build(json!({ "fields": [{ "field": "s", "rules": [{ "search": "a" }] }] }))
        .expect("build");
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
    let node = build(
        json!({ "fields": [{ "field": "s", "rules": [{ "search": "cat", "with": "dog" }] }] }),
    )
    .expect("build");
    crate::nodes::testing::replans(node, batch()).await;
}
