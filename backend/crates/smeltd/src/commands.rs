//! Subcommand implementations. Each one writes its user-facing output to
//! `out` and problem reports to `err`, so tests can capture both instead of
//! reading process stdout/stderr.

use std::io::Write;
use std::path::{Path, PathBuf};

use anyhow::Context;
use smeltd_core::Error;
use smeltd_engine::Registry;

use crate::cli::Command;
use crate::render;

/// Runs one parsed subcommand.
///
/// # Errors
/// Propagates load, validation, run and server errors with file context attached.
pub async fn dispatch(
    command: Command,
    out: &mut impl Write,
    err: &mut impl Write,
) -> anyhow::Result<()> {
    match command {
        Command::Run {
            file,
            params,
            env,
            project,
        } => {
            let opts = RunOptions {
                params,
                env,
                project,
            };
            run(&file, &opts, out, err).await
        }
        Command::Validate { files } => validate(&files, out, err),
        Command::Schema => schema(out),
        Command::Serve { bind } => {
            Ok(smeltd_server::serve(smeltd_server::ServerConfig { bind }).await?)
        }
    }
}

/// Where a run's `${...}` values come from, as given on the command line.
#[derive(Debug, Default)]
struct RunOptions {
    /// `--param NAME=VALUE` pairs.
    params: Vec<(String, String)>,
    /// `--env NAME`: reads `<project>/env/<NAME>.yaml`.
    env: Option<String>,
    /// `--project DIR`.
    project: PathBuf,
}

impl RunOptions {
    /// The run context: given values, the environment file if any, the
    /// process environment and the project folder.
    ///
    /// # Errors
    /// The environment file can't be read ([`Error::Io`]) or has problems
    /// ([`Error::InvalidDefinition`]); the path is returned for reporting.
    fn context(&self) -> Result<smeltd_engine::RunContext, (PathBuf, Error)> {
        let project = std::path::absolute(&self.project).unwrap_or_else(|_| self.project.clone());
        let given = self
            .params
            .iter()
            .map(|(k, v)| (k.clone(), serde_json::Value::String(v.clone())));
        let mut ctx = smeltd_engine::RunContext::new()
            .with_params(given)
            .with_project_dir(&project);
        if let Some(name) = &self.env {
            let path = project.join("env").join(format!("{name}.yaml"));
            let src = std::fs::read_to_string(&path).map_err(|e| (path.clone(), e.into()))?;
            let vars = smeltd_spec::env_file::parse_env_file(&src)
                .map_err(|ds| (path.clone(), Error::InvalidDefinition(ds)))?;
            ctx = ctx.with_env(name, vars);
        }
        Ok(ctx)
    }
}

/// Loads `file`, runs it with the values from `opts`, and prints the report
/// as pretty JSON. If the file has problems, every one is written to `err`
/// (with its line) before failing. Ctrl-C cancels the run; the report then
/// says `cancelled`. A failed run prints its report too, then fails with the
/// first step error.
async fn run(
    file: &Path,
    opts: &RunOptions,
    out: &mut impl Write,
    err: &mut impl Write,
) -> anyhow::Result<()> {
    let ctx = match opts.context() {
        Ok(ctx) => ctx,
        Err((path, Error::InvalidDefinition(ds))) => {
            render::issues(&path, &ds, err)?;
            anyhow::bail!("{} can't be used: {}", path.display(), render::counts(&ds))
        }
        Err((path, e)) => {
            return Err(e).with_context(|| format!("Can't read {}", path.display()));
        }
    };
    let registry = Registry::builtin();
    let cancel = tokio_util::sync::CancellationToken::new();
    let on_ctrl_c = cancel.clone();
    let ctrl_c = tokio::spawn(async move {
        if tokio::signal::ctrl_c().await.is_ok() {
            on_ctrl_c.cancel();
        }
    });
    let result = match std::fs::read_to_string(file) {
        Ok(src) => match registry.load(&src) {
            Ok(def) => smeltd_engine::run_with(&registry, &def, &ctx, &cancel)
                .await
                .map_err(|e| with_lines(e, &src)),
            Err(e) => Err(e),
        },
        Err(e) => Err(e.into()),
    };
    ctrl_c.abort();
    match result {
        Ok(report) => {
            writeln!(out, "{}", serde_json::to_string_pretty(&report)?)?;
            match (report.status, report.first_error()) {
                (smeltd_engine::RunStatus::Succeeded, _) => Ok(()),
                (_, Some(d)) => {
                    render::issues(file, &std::iter::once(d.clone()).collect(), err)?;
                    anyhow::bail!("{} failed: {}", file.display(), d.summary)
                }
                (status, None) => anyhow::bail!("{} {status:?}", file.display()),
            }
        }
        Err(Error::InvalidDefinition(ds)) => {
            render::issues(file, &ds, err)?;
            anyhow::bail!("{} can't run: {}", file.display(), render::counts(&ds))
        }
        Err(e) => Err(e).with_context(|| format!("Can't run {}", file.display())),
    }
}

/// Adds line and column to the problems of a run error, from the file's text.
fn with_lines(e: Error, src: &str) -> Error {
    match e {
        Error::InvalidDefinition(mut ds) => {
            smeltd_spec::source::fill_locations(src, &mut ds);
            Error::InvalidDefinition(ds)
        }
        other => other,
    }
}

/// Prints the JSON Schema of the file format, built from the node/task registry.
fn schema(out: &mut impl Write) -> anyhow::Result<()> {
    let schema = smeltd_engine::Registry::builtin().json_schema();
    writeln!(out, "{}", serde_json::to_string_pretty(&schema)?)?;
    Ok(())
}

/// Checks every file and reports all problems, not just the first. Prints
/// `ok  <path>` for each file without errors (warnings are shown but don't
/// fail), and fails at the end if any file has errors or can't be read.
fn validate(files: &[PathBuf], out: &mut impl Write, err: &mut impl Write) -> anyhow::Result<()> {
    anyhow::ensure!(
        !files.is_empty(),
        "No files given. Pass one or more definition files."
    );
    let mut failed = 0;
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
    anyhow::ensure!(
        failed == 0,
        "{failed} of {} file{} can't be used. See the problems above.",
        files.len(),
        if files.len() == 1 { "" } else { "s" }
    );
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

    /// Writes `src` to a fresh temp file and returns its path.
    fn temp(name: &str, src: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("smeltd-cli-{}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("dir");
        let path = dir.join(name);
        std::fs::write(&path, src).expect("write");
        path
    }

    /// `run FILE` with `--param` pairs and no environment.
    fn run_cmd(file: PathBuf, params: &[(&str, &str)]) -> Command {
        Command::Run {
            file,
            params: params
                .iter()
                .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
                .collect(),
            env: None,
            project: ".".into(),
        }
    }

    /// Runs `dispatch` and returns its result plus captured stdout and stderr.
    async fn capture(command: Command) -> (anyhow::Result<()>, String, String) {
        let (mut out, mut err) = (Vec::new(), Vec::new());
        let result = dispatch(command, &mut out, &mut err).await;
        let text = |b: Vec<u8>| String::from_utf8(b).expect("utf8");
        (result, text(out), text(err))
    }

    /// `run` prints a JSON report with status `succeeded`.
    #[tokio::test]
    async fn run_prints_report() {
        let (result, out, _) = capture(run_cmd(example("hello.pipeline.yaml"), &[])).await;
        result.expect("run");
        let json: serde_json::Value = serde_json::from_str(&out).expect("json");
        assert_eq!(json["status"], "succeeded");
        assert_eq!(json["steps"][1]["records_in"], 3);
    }

    /// A bad node config stops `run` before anything starts, with a location.
    #[tokio::test]
    async fn run_checks_node_configs() {
        let file = temp(
            "cfg.pipeline.yaml",
            "apiVersion: smeltd/v1\nkind: Pipeline\nname: p\nnodes:\n  - { id: g, type: generate_records }\n",
        );
        let (result, _, err) = capture(run_cmd(file.clone(), &[])).await;
        assert!(result.is_err());
        assert!(
            err.starts_with("error: Node \"g\": Missing \"limit\"."),
            "{err}"
        );
        assert!(err.contains(&format!("{}:5:", file.display())), "{err}");
    }

    /// Workflows can't run yet and say so.
    #[tokio::test]
    async fn run_workflow_is_not_supported_yet() {
        let (result, _, _) = capture(run_cmd(example("hello.workflow.yaml"), &[])).await;
        let msg = format!("{:#}", result.expect_err("workflow"));
        assert!(msg.contains("Can't run"), "{msg}");
    }

    /// `run` on a missing file names the file in the error chain.
    #[tokio::test]
    async fn run_missing_file_has_context() {
        let (result, _, _) = capture(run_cmd("nope.yaml".into(), &[])).await;
        assert!(format!("{:#}", result.expect_err("missing")).contains("Can't run nope.yaml"));
    }

    /// `run` on a broken file lists every problem with its place, then fails.
    #[tokio::test]
    async fn run_reports_every_issue() {
        let file = temp(
            "bad.pipeline.yaml",
            "apiVersion: v0\nkind: Pipeline\nname: p\nnodes: []\n",
        );
        let (result, out, err) = capture(run_cmd(file.clone(), &[])).await;
        let msg = result.expect_err("bad").to_string();
        assert!(msg.ends_with("can't run: 1 error"), "{msg}");
        assert!(out.is_empty());
        assert!(
            err.starts_with("error: This file uses apiVersion \"v0\""),
            "{err}"
        );
        assert!(
            err.contains(&format!("{}:1:1 (apiVersion)", file.display())),
            "{err}"
        );
        assert!(err.contains("  cause: unsupported apiVersion"), "{err}");
    }

    /// Pipeline whose generator limit is the `ROWS` parameter.
    const ROWS: &str = "apiVersion: smeltd/v1\nkind: Pipeline\nname: p\nparams:\n  ROWS: { type: integer, required: true }\nnodes:\n  - { id: g, type: generate_records, limit: '${ROWS}' }\n  - { id: l, type: write_to_log }\nlinks: [{ from: g, to: l }]\n";

    /// `--param` values reach the configs; a missing required one points at
    /// its line.
    #[tokio::test]
    async fn run_uses_params() {
        let file = temp("rows.pipeline.yaml", ROWS);
        let (result, out, _) = capture(run_cmd(file.clone(), &[("ROWS", "4")])).await;
        result.expect("run");
        let json: serde_json::Value = serde_json::from_str(&out).expect("json");
        assert_eq!(json["steps"][1]["records_in"], 4);
        assert!(json["run_id"].as_str().is_some_and(|s| s.len() == 36));
        let (result, _, err) = capture(run_cmd(file.clone(), &[])).await;
        assert!(result.is_err());
        assert!(
            err.starts_with("error: Parameter \"ROWS\" is required."),
            "{err}"
        );
        assert!(err.contains(&format!("{}:5:", file.display())), "{err}");
    }

    /// `--env` reads `<project>/env/<name>.yaml`; a missing or broken file is
    /// reported with its path.
    #[tokio::test]
    async fn run_reads_env_file() {
        let file = temp("envrows.pipeline.yaml", ROWS);
        let project = file.parent().expect("dir").join("proj");
        std::fs::create_dir_all(project.join("env")).expect("dir");
        std::fs::write(project.join("env/dev.yaml"), "ROWS: 2\n").expect("write");
        std::fs::write(project.join("env/bad.yaml"), "1x: 2\n").expect("write");
        let cmd = |env: &str| Command::Run {
            file: file.clone(),
            params: vec![],
            env: Some(env.to_owned()),
            project: project.clone(),
        };
        let (result, out, _) = capture(cmd("dev")).await;
        result.expect("run");
        let json: serde_json::Value = serde_json::from_str(&out).expect("json");
        assert_eq!(json["steps"][1]["records_in"], 2);
        let (result, _, err) = capture(cmd("bad")).await;
        let msg = result.expect_err("bad").to_string();
        assert!(msg.contains("bad.yaml can't be used: 1 error"), "{msg}");
        assert!(err.contains("bad.yaml:1:"), "{err}");
        let (result, _, _) = capture(cmd("nope")).await;
        let msg = format!("{:#}", result.expect_err("missing"));
        assert!(
            msg.contains("Can't read") && msg.contains("nope.yaml"),
            "{msg}"
        );
    }

    /// `validate` prints one `ok` line per valid file.
    #[tokio::test]
    async fn validate_lists_each_file() {
        let files = vec![
            example("hello.pipeline.yaml"),
            example("hello.workflow.yaml"),
        ];
        let (result, out, err) = capture(Command::Validate { files }).await;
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
        let (result, out, err) = capture(Command::Validate { files }).await;
        let msg = result.expect_err("bad").to_string();
        assert_eq!(msg, "2 of 4 files can't be used. See the problems above.");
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
