//! `smeltd run` against a run-wide timeout: exit 124 and a `timed_out`
//! report, from the file or from `--timeout`.

use serde_json::Value;

use crate::cli::Command;
use crate::commands::testing::{capture, run_cmd, temp, values};

/// An endless pipeline with the root lines `head`.
fn endless(head: &str) -> String {
    format!(
        "apiVersion: smeltd/v1\nkind: Pipeline\nname: p\n{head}nodes:\n  - {{ id: g, type: generate_records, limit: 100000000000 }}\n  - {{ id: l, type: dummy }}\nlinks: [{{ from: g, to: l }}]\n"
    )
}

/// The file's own `timeout` stops the run: exit 124, report `timed_out`.
#[tokio::test]
async fn file_timeout_exits_124() {
    let file = temp("slow.pipeline.yaml", &endless("timeout: 100ms\n"));
    let (result, out, _) = capture(run_cmd(file, &[])).await;
    assert_eq!(crate::exit::code(&result), 124);
    let msg = result.expect_err("timed out").to_string();
    assert!(
        msg.ends_with("took longer than its timeout and was stopped."),
        "{msg}"
    );
    let report: Value = serde_json::from_str(&out).expect("json");
    assert_eq!(report["status"], "timed_out");
}

/// `--timeout` wins over the file's longer one.
#[tokio::test]
async fn flag_wins_over_file() {
    let file = temp("slower.pipeline.yaml", &endless("timeout: 1h\n"));
    let cmd = Command::Run {
        file,
        values: values(&[]),
        json: true,
        timeout: Some("100ms".parse().expect("span")),
    };
    let (result, _, _) = capture(cmd).await;
    assert_eq!(crate::exit::code(&result), 124);
}
