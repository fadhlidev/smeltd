//! Tests of `smeltd preview`.

use super::*;
use crate::cli::Command;
use crate::commands::testing::{capture, example, temp, values};

/// `preview FILE --node ID` with `limit` and `format`, no values given.
fn cmd(file: std::path::PathBuf, node: &str, limit: usize, format: PreviewFormat) -> Command {
    Command::Preview {
        file,
        node: node.to_owned(),
        port: None,
        errors: false,
        limit,
        format,
        values: values(&[]),
    }
}

/// The default table shows the records with a header, and a note on stderr
/// says when there are more.
#[tokio::test]
async fn shows_a_table() {
    let (r, out, err) = capture(cmd(
        example("hello.pipeline.yaml"),
        "gen",
        2,
        PreviewFormat::Table,
    ))
    .await;
    r.expect(&err);
    assert!(out.contains("| message"), "{out}");
    assert_eq!(out.matches("hello smeltd").count(), 2, "{out}");
    assert_eq!(
        err.trim_end(),
        "First 2 records from node \"gen\"; there are more (raise --limit)."
    );
}

/// JSON is one array of objects; a short output is called complete.
#[tokio::test]
async fn shows_json() {
    let (r, out, err) = capture(cmd(
        example("hello.pipeline.yaml"),
        "gen",
        10,
        PreviewFormat::Json,
    ))
    .await;
    r.expect(&err);
    let v: serde_json::Value = serde_json::from_str(&out).expect("json");
    assert_eq!(v.as_array().expect("array").len(), 3);
    assert_eq!(v[0]["message"], "hello smeltd");
    assert_eq!(err.trim_end(), "3 records from node \"gen\" (all of them).");
}

/// CSV has a header line, then one line per record; `--param` applies.
#[tokio::test]
async fn shows_csv_with_params() {
    let c = Command::Preview {
        file: example("hello.pipeline.yaml"),
        node: "gen".into(),
        port: None,
        errors: false,
        limit: 1,
        format: PreviewFormat::Csv,
        values: values(&[("GREETING", "hi")]),
    };
    let (r, out, err) = capture(c).await;
    r.expect(&err);
    assert_eq!(out, "message\nhi smeltd\n");
}

/// No records still prints a valid empty document.
#[tokio::test]
async fn zero_records() {
    let (r, out, _) = capture(cmd(
        example("hello.pipeline.yaml"),
        "gen",
        0,
        PreviewFormat::Json,
    ))
    .await;
    r.expect("preview");
    assert_eq!(out, "[]\n");
}

/// An unknown node exits 2 with the problem rendered on stderr.
#[tokio::test]
async fn unknown_node() {
    let (r, _, err) = capture(cmd(
        example("hello.pipeline.yaml"),
        "genx",
        5,
        PreviewFormat::Table,
    ))
    .await;
    assert_eq!(crate::exit::code(&r), 2);
    assert!(
        err.contains("There is no node \"genx\". Did you mean \"gen\"?"),
        "{err}"
    );
    assert!(
        r.expect_err("bad")
            .to_string()
            .contains("can't be previewed: 1 error")
    );
}

/// A workflow can't be previewed; a missing file is a plain error.
#[tokio::test]
async fn wrong_inputs() {
    let (r, _, err) = capture(cmd(
        example("hello.workflow.yaml"),
        "start",
        5,
        PreviewFormat::Table,
    ))
    .await;
    assert_eq!(crate::exit::code(&r), 2);
    assert!(err.contains("Only pipelines can be previewed"), "{err}");
    let (r, _, _) = capture(cmd(
        example("missing.pipeline.yaml"),
        "a",
        5,
        PreviewFormat::Table,
    ))
    .await;
    assert_eq!(crate::exit::code(&r), 1);
    assert!(
        r.expect_err("missing")
            .to_string()
            .starts_with("Can't preview ")
    );
}

/// A node failing while running exits 1 with its problem on stderr.
#[tokio::test]
async fn failing_node() {
    let file = temp(
        "fail.pipeline.yaml",
        "apiVersion: smeltd/v1\nkind: Pipeline\nname: p\nnodes:\n  - id: g\n    type: generate_records\n    limit: 2\n    fields:\n      - { name: n, type: string, value: x }\n  - id: s\n    type: select_values\n    fields:\n      - { name: n, type: integer }\nlinks:\n  - { from: g, to: s }\n",
    );
    let (r, _, err) = capture(cmd(file, "s", 5, PreviewFormat::Table)).await;
    assert_eq!(crate::exit::code(&r), 1, "{err}");
    assert!(r.expect_err("fails").to_string().contains("failed: "));
    assert!(err.starts_with("error: "), "{err}");
}

/// Writing a whole stream of formats leaves nothing unflushed: each format
/// ends with a newline.
#[test]
fn formats_end_with_newline() {
    for f in [PreviewFormat::Table, PreviewFormat::Json] {
        let mut out = Vec::new();
        write_records(&[], f, &mut out).expect("write");
        assert!(out.ends_with(b"\n"), "{f:?}");
    }
}
