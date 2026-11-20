//! `smeltd validate` and `smeltd schema`: check definition files without
//! running them, and print the file format's JSON Schema.

use std::io::Write;
use std::path::PathBuf;

use smeltd_engine::Registry;

use crate::exit::{Exit, Failure};
use crate::render;

/// Prints the JSON Schema of the file format, built from the node/task registry.
pub(super) fn schema(out: &mut impl Write) -> anyhow::Result<()> {
    let schema = smeltd_engine::Registry::builtin().json_schema();
    writeln!(out, "{}", serde_json::to_string_pretty(&schema)?)?;
    Ok(())
}

/// Checks every file and reports all problems, not just the first. Prints
/// `ok  <path>` for each file without errors (warnings are shown but don't
/// fail), and fails at the end if any file has errors or can't be read.
pub(super) fn validate(
    files: &[PathBuf],
    out: &mut impl Write,
    err: &mut impl Write,
) -> anyhow::Result<()> {
    anyhow::ensure!(
        !files.is_empty(),
        "No files given. Pass one or more definition files."
    );
    // Unreadable files exit 1, files with problems 2.
    let (mut failed, mut unreadable) = (0, 0);
    for file in files {
        let src = match std::fs::read_to_string(file) {
            Ok(src) => src,
            Err(e) => {
                writeln!(
                    err,
                    "error: Can't read this file.\n  --> {}\n  cause: {e}",
                    file.display()
                )?;
                failed += 1;
                unreadable += 1;
                continue;
            }
        };
        let (_, issues) = Registry::builtin().check_source(&src);
        render::issues(file, &issues, err)?;
        if issues.has_errors() {
            failed += 1;
        } else {
            writeln!(out, "ok  {}", file.display())?;
        }
    }
    if failed == 0 {
        return Ok(());
    }
    let msg = format!(
        "{failed} of {} file{} can't be used. See the problems above.",
        files.len(),
        if files.len() == 1 { "" } else { "s" }
    );
    let exit = if unreadable == failed {
        Exit::Failed
    } else {
        Exit::Invalid
    };
    Err(Failure::error(exit, msg))
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use super::*;
    use crate::cli::Command;
    use crate::commands::testing::{capture, example, temp};

    /// `validate` prints one `ok` line per valid file.
    #[tokio::test]
    async fn validate_lists_each_file() {
        let files = vec![
            example("hello.pipeline.yaml"),
            example("hello.workflow.yaml"),
        ];
        let (result, out, err) = capture(Command::Validate { paths: files }).await;
        result.expect("validate");
        assert_eq!(out.lines().filter(|l| l.starts_with("ok  ")).count(), 2);
        assert_eq!(err, "");
    }

    /// `validate` checks every file, reports each problem, and fails at the end.
    #[tokio::test]
    async fn validate_checks_all_files() {
        let files = vec![
            example("hello.pipeline.yaml"),
            "bad.yaml".into(),
            temp(
                "typo.pipeline.yaml",
                "apiVersion: smeltd/v1\nkind: Pipline\n",
            ),
            example("hello.workflow.yaml"),
        ];
        let (result, out, err) = capture(Command::Validate { paths: files }).await;
        assert_eq!(crate::exit::code(&result), 2, "a file has problems");
        let msg = result.expect_err("bad").to_string();
        assert_eq!(msg, "2 of 4 files can't be used. See the problems above.");
        let missing = vec![PathBuf::from("gone.yaml")];
        let (result, _, _) = capture(Command::Validate { paths: missing }).await;
        assert_eq!(crate::exit::code(&result), 1, "only unreadable files");
        assert_eq!(out.lines().count(), 2, "{out}");
        assert!(
            err.contains("error: Can't read this file.\n  --> bad.yaml\n  cause: "),
            "{err}"
        );
        assert!(err.contains("Did you mean \"Pipeline\"?"), "{err}");
    }

    /// `schema` prints a draft 2020-12 JSON Schema covering both kinds.
    #[tokio::test]
    async fn schema_prints_json_schema() {
        let (result, out, _) = capture(Command::Schema).await;
        result.expect("schema");
        let json: serde_json::Value = serde_json::from_str(&out).expect("json");
        assert_eq!(
            json["$schema"],
            "https://json-schema.org/draft/2020-12/schema"
        );
        assert_eq!(json["oneOf"].as_array().map(Vec::len), Some(2));
    }

    /// An empty file list is an error. Clap forbids it too; this guards direct callers.
    #[test]
    fn validate_requires_files() {
        assert!(validate(&[], &mut Vec::new(), &mut Vec::new()).is_err());
    }
}
