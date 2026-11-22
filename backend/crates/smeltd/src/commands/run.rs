//! `smeltd run`: loads a definition, runs it and reports the outcome.

use std::io::Write;
use std::path::Path;

use anyhow::Context;
use smeltd_core::Error;
use smeltd_engine::Registry;

use super::{RunOptions, definition_dir};
use crate::exit::{Exit, Failure};
use crate::render;

/// Loads `file`, runs it with the values from `opts`, and prints the report:
/// a summary table, or the full report as pretty JSON with `json`. If the
/// file has problems, every one is written to `err` (with its line) before
/// failing. Ctrl-C cancels the run; the report then
/// says `cancelled`. `timeout` (else the file's own `timeout:`) stops a run
/// that takes too long; the report then says `timed_out`. A failed run prints its report too, then fails with the
/// first step error. Exit codes are set as described in [`crate::exit`].
pub(super) async fn run(
    file: &Path,
    opts: &RunOptions,
    timeout: Option<std::time::Duration>,
    json: bool,
    out: &mut impl Write,
    err: &mut impl Write,
) -> anyhow::Result<()> {
    let ctx = opts
        .context_or_fail(err)?
        .with_definition_dir(definition_dir(file))
        .with_timeout(timeout);
    let cancel = tokio_util::sync::CancellationToken::new();
    let on_ctrl_c = cancel.clone();
    let ctrl_c = tokio::spawn(async move {
        if tokio::signal::ctrl_c().await.is_ok() {
            on_ctrl_c.cancel();
        }
    });
    let result = run_until(file, &ctx, &cancel, json, out, err).await;
    ctrl_c.abort();
    result
}

/// Body of [`run`] once the context is ready: loads, runs until done or
/// `cancel`, prints the report and turns its status into the result.
async fn run_until(
    file: &Path,
    ctx: &smeltd_engine::RunContext,
    cancel: &tokio_util::sync::CancellationToken,
    json: bool,
    out: &mut impl Write,
    err: &mut impl Write,
) -> anyhow::Result<()> {
    let registry = Registry::builtin();
    let result = match std::fs::read_to_string(file) {
        Ok(src) => match registry.load(&src) {
            Ok(def) => smeltd_engine::run_with(&registry, &def, ctx, cancel)
                .await
                .map_err(|e| with_lines(e, &src)),
            Err(e) => Err(e),
        },
        Err(e) => Err(e.into()),
    };
    match result {
        Ok(report) => {
            if json {
                writeln!(out, "{}", serde_json::to_string_pretty(&report)?)?;
            } else {
                writeln!(out, "{}", super::summary::report(&report))?;
            }
            match (report.status, report.first_error()) {
                (smeltd_engine::RunStatus::Succeeded, _) => Ok(()),
                (smeltd_engine::RunStatus::Cancelled, _) => Err(Failure::error(
                    Exit::Cancelled,
                    format!("{} was cancelled.", file.display()),
                )),
                (smeltd_engine::RunStatus::TimedOut, _) => Err(Failure::error(
                    Exit::TimedOut,
                    format!(
                        "{} took longer than its timeout and was stopped.",
                        file.display()
                    ),
                )),
                (_, Some(d)) => {
                    render::issues(file, &std::iter::once(d.clone()).collect(), err)?;
                    let msg = format!("{} failed: {}", file.display(), d.summary);
                    Err(Failure::error(Exit::Failed, msg))
                }
                (_, None) => Err(Failure::error(
                    Exit::Failed,
                    format!("{} failed.", file.display()),
                )),
            }
        }
        Err(Error::InvalidDefinition(ds)) => {
            render::issues(file, &ds, err)?;
            let msg = format!("{} can't run: {}", file.display(), render::counts(&ds));
            Err(Failure::error(Exit::Invalid, msg))
        }
        Err(e) => Err(e).with_context(|| format!("Can't run {}", file.display())),
    }
}

/// Adds line and column to the problems of a run error, from the file's text.
pub(super) fn with_lines(e: Error, src: &str) -> Error {
    match e {
        Error::InvalidDefinition(mut ds) => {
            smeltd_spec::source::fill_locations(src, &mut ds);
            Error::InvalidDefinition(ds)
        }
        other => other,
    }
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use smeltd_engine::secrets::StoreLocation;

    use super::*;
    use crate::cli::{Command, SecretCommand, ValueArgs};
    use crate::commands::testing::{capture, example, run_cmd, secret_cmd, store_at, temp};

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

    /// Workflows run; their pipelines are found next to the workflow file,
    /// whatever the current folder.
    #[tokio::test]
    async fn run_workflow_runs_its_pipelines() {
        let (result, out, _) = capture(run_cmd(example("hello.workflow.yaml"), &[])).await;
        result.expect("workflow");
        let report: serde_json::Value = serde_json::from_str(&out).expect("json");
        assert_eq!(report["kind"], "workflow");
        assert_eq!(report["status"], "succeeded");
        let status: Vec<_> = report["steps"]
            .as_array()
            .expect("steps")
            .iter()
            .map(|s| {
                (
                    s["id"].as_str().unwrap_or(""),
                    s["status"].as_str().unwrap_or(""),
                )
            })
            .collect();
        assert_eq!(
            status,
            [
                ("start", "succeeded"),
                ("setup", "succeeded"),
                ("hello", "succeeded"),
                ("done", "succeeded"),
                ("failed", "skipped")
            ]
        );
    }

    /// A file name without a folder runs from the current one.
    #[test]
    fn definition_dir_is_absolute() {
        let here = std::env::current_dir().expect("cwd");
        assert_eq!(definition_dir(Path::new("w.yaml")), here);
        assert_eq!(definition_dir(Path::new("/a/w.yaml")), Path::new("/a"));
    }

    /// A cancelled run prints its report and exits 130.
    #[tokio::test]
    async fn run_cancelled_exits_130() {
        let file = temp(
            "cancel.pipeline.yaml",
            "apiVersion: smeltd/v1\nkind: Pipeline\nname: p\nnodes:\n  - { id: g, type: generate_records, limit: 100000000 }\n  - { id: l, type: write_to_log }\nlinks: [{ from: g, to: l }]\n",
        );
        let cancel = tokio_util::sync::CancellationToken::new();
        cancel.cancel();
        let (mut out, mut err) = (Vec::new(), Vec::new());
        let ctx = smeltd_engine::RunContext::new();
        let result = run_until(&file, &ctx, &cancel, true, &mut out, &mut err).await;
        assert_eq!(crate::exit::code(&result), 130);
        assert!(
            result
                .expect_err("cancelled")
                .to_string()
                .ends_with("was cancelled.")
        );
        let report: serde_json::Value = serde_json::from_slice(&out).expect("json");
        assert_eq!(report["status"], "cancelled");
    }

    /// A run whose step fails exits 1 and names the step's problem.
    #[tokio::test]
    async fn run_failed_exits_1() {
        let file = temp(
            "fails.workflow.yaml",
            "apiVersion: smeltd/v1\nkind: Workflow\nname: w\ntasks:\n  - { id: s, type: start }\n  - { id: a, type: abort, message: stop }\nedges: [{ from: s, to: a }]\n",
        );
        let (result, out, err) = capture(run_cmd(file.clone(), &[])).await;
        assert_eq!(crate::exit::code(&result), 1);
        assert!(
            result
                .expect_err("failed")
                .to_string()
                .ends_with("failed: stop")
        );
        assert!(out.contains("\"failed\""), "{out}");
        assert!(err.starts_with("error: stop"), "{err}");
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
        assert_eq!(crate::exit::code(&result), 2);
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
        assert_eq!(crate::exit::code(&result), 2);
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
            values: ValueArgs {
                params: vec![],
                env: Some(env.to_owned()),
                project: project.clone(),
            },
            json: true,
            timeout: None,
        };
        let (result, out, _) = capture(cmd("dev")).await;
        result.expect("run");
        let json: serde_json::Value = serde_json::from_str(&out).expect("json");
        assert_eq!(json["steps"][1]["records_in"], 2);
        let (result, _, err) = capture(cmd("bad")).await;
        assert_eq!(crate::exit::code(&result), 2);
        let msg = result.expect_err("bad").to_string();
        assert!(msg.contains("bad.yaml can't be used: 1 error"), "{msg}");
        assert!(err.contains("bad.yaml:1:"), "{err}");
        let (result, _, _) = capture(cmd("nope")).await;
        assert_eq!(crate::exit::code(&result), 1);
        let msg = format!("{:#}", result.expect_err("missing"));
        assert!(
            msg.contains("Can't read") && msg.contains("nope.yaml"),
            "{msg}"
        );
    }

    /// `${secret:NAME}` in a run reads the store given by the location.
    #[tokio::test]
    async fn run_reads_secrets() {
        let at = store_at("run-secret");
        secret_cmd(
            &at,
            SecretCommand::Set {
                name: "ROWS".into(),
            },
            "5\n",
        )
        .0
        .expect("set");
        let file = temp(
            "secret.pipeline.yaml",
            "apiVersion: smeltd/v1\nkind: Pipeline\nname: p\nnodes:\n  - { id: g, type: generate_records, limit: 2, fields: [{ name: pw, value: '${secret:ROWS}' }] }\n  - { id: l, type: write_to_log }\nlinks: [{ from: g, to: l }]\n",
        );
        let opts = RunOptions {
            params: vec![],
            env: None,
            project: ".".into(),
            store: at.clone(),
        };
        let (mut out, mut err) = (Vec::new(), Vec::new());
        run(&file, &opts, None, true, &mut out, &mut err)
            .await
            .expect("run");
        let json: serde_json::Value = serde_json::from_slice(&out).expect("json");
        assert_eq!(json["steps"][1]["records_in"], 2);
        let broken = StoreLocation {
            key: Some("bad".into()),
            ..at
        };
        let opts = RunOptions {
            store: broken,
            ..opts
        };
        let msg = format!(
            "{:#}",
            run(&file, &opts, None, true, &mut out, &mut err)
                .await
                .expect_err("key")
        );
        assert!(msg.contains("Can't open the secret store"), "{msg}");
    }
}

#[cfg(test)]
mod timeout_tests;
