//! Tests of `set_files_in_result`.

use std::path::PathBuf;
use std::sync::Arc;

use arrow_array::{ArrayRef, Int64Array, LargeStringArray, RecordBatch, StringArray};
use serde_json::json;
use smeltd_core::Diagnostic;

use super::*;
use crate::RunContext;
use crate::nodes::testing::{config, io};

/// Batch with a text `f` holding `names` and an integer `n`.
fn batch(names: &[Option<&str>]) -> RecordBatch {
    let f: ArrayRef = Arc::new(StringArray::from(names.to_vec()));
    let n: ArrayRef = Arc::new(Int64Array::from_iter_values(0..names.len() as i64));
    RecordBatch::try_from_iter([("f", f), ("n", n)]).expect("batch")
}

/// Variables of a run started from the folder `/w`.
fn vars() -> Arc<RunVars> {
    let ctx = RunContext::new()
        .with_process_env(std::iter::empty::<(String, String)>())
        .with_project_dir("/w");
    Arc::new(RunVars::new(ctx, Default::default(), String::new()))
}

/// Runs the node on `input`; returns (sent batches, files added). With
/// `listen` false the output receiver is dropped up front.
async fn run(
    cfg: serde_json::Value,
    input: Vec<RecordBatch>,
    listen: bool,
) -> Result<(Vec<RecordBatch>, Vec<PathBuf>), Diagnostic> {
    let node = SetFilesInResult::build(config(cfg))?;
    let (tx, rx) = async_channel::unbounded();
    for b in input {
        tx.try_send(b).expect("send");
    }
    drop(tx);
    let (mut io, out) = io(Some(rx));
    io.vars = vars();
    let result = Arc::clone(&io.result);
    let out = listen.then_some(out);
    node.run(io).await?;
    let sent = out
        .map(|o| std::iter::from_fn(|| o.try_recv().ok()).collect())
        .unwrap_or_default();
    Ok((sent, result.take().1))
}

/// Path of a diagnostic, as text.
fn path(d: &Diagnostic) -> Option<String> {
    d.location.path.as_ref().map(ToString::to_string)
}

/// Every name is added in order (relative ones from the run's folder,
/// remote ones as written) and the records pass on unchanged.
#[tokio::test]
async fn adds_files_and_forwards() {
    let input = vec![
        batch(&[Some("/a/x.csv"), Some("in/y.csv")]),
        batch(&[Some("s3://b/k/z.json")]),
    ];
    let (sent, files) = run(json!({ "field": "f" }), input.clone(), true)
        .await
        .expect("run");
    assert_eq!(sent, input);
    let want: Vec<PathBuf> = ["/a/x.csv", "/w/in/y.csv", "s3://b/k/z.json"]
        .map(PathBuf::from)
        .to_vec();
    assert_eq!(files, want);
}

/// Null and empty names add nothing; the same name twice is kept twice.
#[tokio::test]
async fn skips_missing_names_keeps_duplicates() {
    let input = vec![batch(&[None, Some(""), Some("/a"), Some("/a")])];
    let (sent, files) = run(json!({ "field": "f" }), input, true)
        .await
        .expect("run");
    assert_eq!(sent[0].num_rows(), 4);
    assert_eq!(files, [PathBuf::from("/a"), PathBuf::from("/a")]);
}

/// With nobody listening downstream it still adds every file.
#[tokio::test]
async fn adds_when_nobody_listens() {
    let input = vec![batch(&[Some("/a")]), batch(&[Some("/b")])];
    let (sent, files) = run(json!({ "field": "f" }), input, false)
        .await
        .expect("run");
    assert!(sent.is_empty());
    assert_eq!(files.len(), 2);
}

/// Other text layouts are read too.
#[tokio::test]
async fn reads_large_text() {
    let f: ArrayRef = Arc::new(LargeStringArray::from(vec!["/a", "/b"]));
    let b = RecordBatch::try_from_iter([("f", f)]).expect("batch");
    let (_, files) = run(json!({ "field": "f" }), vec![b], true)
        .await
        .expect("run");
    assert_eq!(files, [PathBuf::from("/a"), PathBuf::from("/b")]);
}

/// No input adds nothing.
#[tokio::test]
async fn no_input_adds_nothing() {
    let (sent, files) = run(json!({ "field": "f" }), Vec::new(), true)
        .await
        .expect("run");
    assert!(sent.is_empty() && files.is_empty());
}

/// A missing or non-text field fails at `field`.
#[tokio::test]
async fn rejects_bad_fields() {
    let missing = run(json!({ "field": "g" }), vec![batch(&[Some("/a")])], true)
        .await
        .expect_err("missing");
    assert_eq!(path(&missing).as_deref(), Some("field"));
    let typed = run(json!({ "field": "n" }), vec![batch(&[Some("/a")])], true)
        .await
        .expect_err("integer");
    assert_eq!(path(&typed).as_deref(), Some("field"));
    assert!(typed.summary.contains("integer"), "{}", typed.summary);
}

/// A bad remote name fails the node, naming the file.
#[tokio::test]
async fn rejects_bad_names() {
    let d = run(json!({ "field": "f" }), vec![batch(&[Some("s3://")])], true)
        .await
        .expect_err("bad name");
    assert!(
        d.detail.as_deref().unwrap_or_default().contains("s3://"),
        "{d:?}"
    );
}

/// Records whose fields change get a fresh plan; the same fields reuse it.
#[tokio::test]
async fn replans_on_new_fields() {
    let node = SetFilesInResult::build(config(json!({ "field": "f" }))).expect("build");
    crate::nodes::testing::replans(node, batch(&[Some("/a"), None])).await;
}

/// An empty or missing `field` is rejected.
#[test]
fn checks_config() {
    let r = crate::registry::Registry::builtin();
    let check = |v: serde_json::Value| {
        let cfg = serde_json::from_value(v).expect("map");
        r.check_node_config("t", "set_files_in_result", &cfg)
    };
    assert!(check(json!({ "field": "f" })).is_ok());
    assert!(check(json!({})).is_err());
    assert!(check(json!({ "field": "f", "x": 1 })).is_err());
    let d = SetFilesInResult::build(config(json!({ "field": " " })))
        .err()
        .expect("empty");
    assert_eq!(path(&d).as_deref(), Some("field"));
}
