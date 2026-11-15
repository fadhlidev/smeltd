//! Subcommand implementations. Each one writes its user-facing output to `out`,
//! so tests can capture it instead of reading process stdout.

use std::io::Write;
use std::path::{Path, PathBuf};

use anyhow::Context;
use smeltd_spec::Definition;

use crate::cli::Command;

/// Runs one parsed subcommand.
///
/// # Errors
/// Propagates load, validation, run and server errors with file context attached.
pub async fn dispatch(command: Command, out: &mut impl Write) -> anyhow::Result<()> {
    match command {
        Command::Run { file } => run(&file, out).await,
        Command::Validate { files } => validate(&files, out),
        Command::Schema => schema(out),
        Command::Serve { bind } => {
            Ok(smeltd_server::serve(smeltd_server::ServerConfig { bind }).await?)
        }
    }
}

/// Loads `file`, runs it, and prints the report as pretty JSON.
async fn run(file: &Path, out: &mut impl Write) -> anyhow::Result<()> {
    let def = Definition::from_path(file).with_context(|| format!("loading {}", file.display()))?;
    let report = smeltd_engine::run(&def).await?;
    writeln!(out, "{}", serde_json::to_string_pretty(&report)?)?;
    Ok(())
}

/// Prints the JSON Schema of the file format, built from the node/task registry.
fn schema(out: &mut impl Write) -> anyhow::Result<()> {
    let schema = smeltd_engine::Registry::builtin().json_schema();
    writeln!(out, "{}", serde_json::to_string_pretty(&schema)?)?;
    Ok(())
}

/// Validates each file in order and prints `ok  <path>` for each.
/// Stops at the first invalid file so the error points at a single cause.
fn validate(files: &[PathBuf], out: &mut impl Write) -> anyhow::Result<()> {
    anyhow::ensure!(!files.is_empty(), "no files given");
    for file in files {
        Definition::from_path(file).with_context(|| format!("invalid {}", file.display()))?;
        writeln!(out, "ok  {}", file.display())?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Path to a bundled example definition.
    fn example(name: &str) -> PathBuf {
        Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../examples")
            .join(name)
    }

    /// Runs `dispatch` and returns its captured output as a string.
    async fn capture(command: Command) -> anyhow::Result<String> {
        let mut out = Vec::new();
        dispatch(command, &mut out).await?;
        Ok(String::from_utf8(out)?)
    }

    /// `run` prints a JSON report with status `succeeded`.
    #[tokio::test]
    async fn run_prints_report() {
        let text = capture(Command::Run {
            file: example("hello.pipeline.yaml"),
        })
        .await
        .expect("run");
        let json: serde_json::Value = serde_json::from_str(&text).expect("json");
        assert_eq!(json["status"], "succeeded");
    }

    /// `run` on a missing file names the file in the error chain.
    #[tokio::test]
    async fn run_missing_file_has_context() {
        let err = capture(Command::Run {
            file: "nope.yaml".into(),
        })
        .await
        .expect_err("missing");
        assert!(format!("{err:#}").contains("loading nope.yaml"));
    }

    /// `validate` prints one `ok` line per valid file.
    #[tokio::test]
    async fn validate_lists_each_file() {
        let files = vec![
            example("hello.pipeline.yaml"),
            example("hello.workflow.yaml"),
        ];
        let text = capture(Command::Validate { files })
            .await
            .expect("validate");
        assert_eq!(text.lines().filter(|l| l.starts_with("ok  ")).count(), 2);
    }

    /// `validate` stops at the first bad file and reports which one it was.
    #[tokio::test]
    async fn validate_stops_at_first_error() {
        let files = vec![
            example("hello.pipeline.yaml"),
            "bad.yaml".into(),
            example("hello.workflow.yaml"),
        ];
        let mut out = Vec::new();
        let err = dispatch(Command::Validate { files }, &mut out)
            .await
            .expect_err("bad");
        assert!(format!("{err:#}").contains("invalid bad.yaml"));
        assert_eq!(String::from_utf8(out).expect("utf8").lines().count(), 1);
    }

    /// `schema` prints a draft 2020-12 JSON Schema covering both kinds.
    #[tokio::test]
    async fn schema_prints_json_schema() {
        let text = capture(Command::Schema).await.expect("schema");
        let json: serde_json::Value = serde_json::from_str(&text).expect("json");
        assert_eq!(
            json["$schema"],
            "https://json-schema.org/draft/2020-12/schema"
        );
        assert!(json["$defs"]["Pipeline"].is_object() && json["$defs"]["Workflow"].is_object());
    }

    /// An empty file list is an error. Clap forbids it too; this guards direct callers.
    #[test]
    fn validate_requires_files() {
        assert!(validate(&[], &mut Vec::new()).is_err());
    }
}
