//! Subcommand implementations. Each one writes its user-facing output to
//! `out` and problem reports to `err`, so tests can capture both instead of
//! reading process stdout/stderr.

use std::io::Write;
use std::path::{Path, PathBuf};

use std::io::Read;

use anyhow::Context;
use smeltd_core::Error;
use smeltd_engine::Registry;
use smeltd_engine::secrets::{Secrets, StoreLocation};

use crate::cli::{Command, ConnectionArgs, ConnectionCommand, SecretCommand};
use crate::exit::{Exit, Failure};
use crate::render;

/// Runs one parsed subcommand. `store` is where the secret store lives;
/// `input` is stdin (secret values).
///
/// # Errors
/// Propagates load, validation, run, secret and server errors with file
/// context attached.
pub async fn dispatch(
    command: Command,
    store: &StoreLocation,
    input: &mut impl Read,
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
                store: store.clone(),
            };
            run(&file, &opts, out, err).await
        }
        Command::Connection(cmd) => {
            let (ConnectionCommand::Test { args, .. } | ConnectionCommand::Schema { args, .. }) =
                &cmd;
            let opts = RunOptions::for_connection(args, store);
            crate::connection::run(cmd, &opts, out, err).await
        }
        Command::Secret(cmd) => secret(cmd, store, input, out),
        Command::Validate { files } => validate(&files, out, err),
        Command::Fmt { files, check } => crate::format::run(&files, check, out, err),
        Command::Schema => schema(out),
        Command::Serve { bind } => {
            let secrets = store.clone();
            Ok(smeltd_server::serve(smeltd_server::ServerConfig { bind, secrets }).await?)
        }
    }
}

/// Where a run's `${...}` values come from, as given on the command line.
#[derive(Debug)]
pub(crate) struct RunOptions {
    /// `--param NAME=VALUE` pairs.
    params: Vec<(String, String)>,
    /// `--env NAME`: reads `<project>/env/<NAME>.yaml`.
    env: Option<String>,
    /// `--project DIR`.
    project: PathBuf,
    /// Local secret store for `${secret:NAME}`.
    store: StoreLocation,
}

impl RunOptions {
    /// The options of a `smeltd connection` action.
    fn for_connection(args: &ConnectionArgs, store: &StoreLocation) -> Self {
        Self {
            params: args.params.clone(),
            env: args.env.clone(),
            project: args.project.clone(),
            store: store.clone(),
        }
    }

    /// The project folder, absolute when possible.
    pub(crate) fn project_dir(&self) -> PathBuf {
        std::path::absolute(&self.project).unwrap_or_else(|_| self.project.clone())
    }

    /// [`RunOptions::context`], its problems reported to `err` and turned
    /// into the command's error.
    ///
    /// # Errors
    /// See [`RunOptions::context`]: a bad environment file exits 2.
    pub(crate) fn context_or_fail(
        &self,
        err: &mut impl Write,
    ) -> anyhow::Result<smeltd_engine::RunContext> {
        match self.context() {
            Ok(ctx) => Ok(ctx),
            Err((path, Error::InvalidDefinition(ds))) => {
                render::issues(&path, &ds, err)?;
                let msg = format!("{} can't be used: {}", path.display(), render::counts(&ds));
                Err(Failure::error(Exit::Invalid, msg))
            }
            Err((path, e)) if path == self.store.file => {
                Err(e).with_context(|| format!("Can't open the secret store {}", path.display()))
            }
            Err((path, e)) => Err(e).with_context(|| format!("Can't read {}", path.display())),
        }
    }

    /// The run context: given values, the environment file if any, the
    /// process environment, the secret store and the project folder.
    ///
    /// # Errors
    /// The secret store or environment file can't be read ([`Error::Io`]) or
    /// the environment file has problems ([`Error::InvalidDefinition`]); the
    /// path is returned for reporting.
    fn context(&self) -> Result<smeltd_engine::RunContext, (PathBuf, Error)> {
        let project = self.project_dir();
        let given = self
            .params
            .iter()
            .map(|(k, v)| (k.clone(), serde_json::Value::String(v.clone())));
        let secrets = Secrets::for_run(std::env::vars(), &self.store)
            .map_err(|e| (self.store.file.clone(), Error::Io(std::io::Error::other(e))))?;
        let mut ctx = smeltd_engine::RunContext::new()
            .with_params(given)
            .with_project_dir(&project)
            .with_secrets(secrets);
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

/// Folder holding `file`, absolute when possible: where relative file names
/// in its step configs (e.g. `run_pipeline`) start.
fn definition_dir(file: &Path) -> PathBuf {
    let file = std::path::absolute(file).unwrap_or_else(|_| file.to_path_buf());
    file.parent().map(Path::to_path_buf).unwrap_or_default()
}

/// Loads `file`, runs it with the values from `opts`, and prints the report
/// as pretty JSON. If the file has problems, every one is written to `err`
/// (with its line) before failing. Ctrl-C cancels the run; the report then
/// says `cancelled`. A failed run prints its report too, then fails with the
/// first step error. Exit codes are set as described in [`crate::exit`].
async fn run(
    file: &Path,
    opts: &RunOptions,
    out: &mut impl Write,
    err: &mut impl Write,
) -> anyhow::Result<()> {
    let ctx = opts
        .context_or_fail(err)?
        .with_definition_dir(definition_dir(file));
    let cancel = tokio_util::sync::CancellationToken::new();
    let on_ctrl_c = cancel.clone();
    let ctrl_c = tokio::spawn(async move {
        if tokio::signal::ctrl_c().await.is_ok() {
            on_ctrl_c.cancel();
        }
    });
    let result = run_until(file, &ctx, &cancel, out, err).await;
    ctrl_c.abort();
    result
}

/// Body of [`run`] once the context is ready: loads, runs until done or
/// `cancel`, prints the report and turns its status into the result.
async fn run_until(
    file: &Path,
    ctx: &smeltd_engine::RunContext,
    cancel: &tokio_util::sync::CancellationToken,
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
            writeln!(out, "{}", serde_json::to_string_pretty(&report)?)?;
            match (report.status, report.first_error()) {
                (smeltd_engine::RunStatus::Succeeded, _) => Ok(()),
                (smeltd_engine::RunStatus::Cancelled, _) => Err(Failure::error(
                    Exit::Cancelled,
                    format!("{} was cancelled.", file.display()),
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
fn with_lines(e: Error, src: &str) -> Error {
    match e {
        Error::InvalidDefinition(mut ds) => {
            smeltd_spec::source::fill_locations(src, &mut ds);
            Error::InvalidDefinition(ds)
        }
        other => other,
    }
}

/// Runs one `smeltd secret` action on the store at `at`. `set` reads the
/// value from `input` and drops one trailing newline; `get` prints the value;
/// `list` prints names only.
///
/// # Errors
/// Unknown name (`get`, `rm`), invalid name, or a store/key problem.
fn secret(
    cmd: SecretCommand,
    at: &StoreLocation,
    input: &mut impl Read,
    out: &mut impl Write,
) -> anyhow::Result<()> {
    let open = |write| {
        at.open(write)
            .with_context(|| format!("Can't open the secret store {}", at.file.display()))
    };
    let missing = |name: &str| anyhow::anyhow!("No secret named \"{name}\".");
    match cmd {
        SecretCommand::Set { name } => {
            let mut value = String::new();
            input
                .read_to_string(&mut value)
                .context("Can't read the secret value from stdin")?;
            let value = value
                .strip_suffix('\n')
                .map_or(value.as_str(), |v| v.strip_suffix('\r').unwrap_or(v));
            let mut store = open(true)?;
            store.set(&name, value).context("Can't store the secret")?;
            store.save()?;
            writeln!(out, "stored {name}")?;
        }
        SecretCommand::Get { name } => {
            let value = open(false)?
                .get(&name)
                .context("Can't read the secret")?
                .ok_or_else(|| missing(&name))?;
            writeln!(out, "{value}")?;
        }
        SecretCommand::List => {
            for name in open(false)?.names() {
                writeln!(out, "{name}")?;
            }
        }
        SecretCommand::Rm { name } => {
            let mut store = open(false)?;
            if !store.remove(&name) {
                return Err(missing(&name));
            }
            store.save()?;
            writeln!(out, "removed {name}")?;
        }
    }
    Ok(())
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

    /// Runs `dispatch` (empty stdin, empty secret store) and returns its
    /// result plus captured stdout and stderr.
    async fn capture(command: Command) -> (anyhow::Result<()>, String, String) {
        let (mut out, mut err) = (Vec::new(), Vec::new());
        let store = store_at("capture");
        let result = dispatch(command, &store, &mut std::io::empty(), &mut out, &mut err).await;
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
        let result = run_until(&file, &ctx, &cancel, &mut out, &mut err).await;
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
            params: vec![],
            env: Some(env.to_owned()),
            project: project.clone(),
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

    /// Store location in a fresh folder for one test.
    fn store_at(name: &str) -> StoreLocation {
        let dir = std::env::temp_dir().join(format!("smeltd-cli-{}-{name}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        StoreLocation {
            file: dir.join("secrets.json"),
            key_file: dir.join("master.key"),
            key: None,
        }
    }

    /// Runs one `secret` action with `stdin` as input.
    fn secret_cmd(
        at: &StoreLocation,
        cmd: SecretCommand,
        stdin: &str,
    ) -> (anyhow::Result<()>, String) {
        let mut out = Vec::new();
        let result = secret(cmd, at, &mut stdin.as_bytes(), &mut out);
        (result, String::from_utf8(out).expect("utf8"))
    }

    /// set / list / get / rm round trip; values come from stdin.
    #[test]
    fn secret_round_trip() {
        let at = store_at("secret");
        let set = |n: &str| SecretCommand::Set { name: n.into() };
        let get = |n: &str| SecretCommand::Get { name: n.into() };
        let (r, out) = secret_cmd(&at, set("DB"), "pa ss\r\n");
        r.expect("set");
        assert_eq!(out, "stored DB\n");
        secret_cmd(&at, set("API"), "k").0.expect("set");
        let (r, out) = secret_cmd(&at, SecretCommand::List, "");
        r.expect("list");
        assert_eq!(out, "API\nDB\n");
        let (r, out) = secret_cmd(&at, get("DB"), "");
        r.expect("get");
        assert_eq!(out, "pa ss\n");
        let text = std::fs::read_to_string(&at.file).expect("file");
        assert!(!text.contains("pa ss"));
        let (r, out) = secret_cmd(&at, SecretCommand::Rm { name: "DB".into() }, "");
        r.expect("rm");
        assert_eq!(out, "removed DB\n");
        let msg = secret_cmd(&at, get("DB"), "")
            .0
            .expect_err("gone")
            .to_string();
        assert_eq!(msg, "No secret named \"DB\".");
        let msg = secret_cmd(&at, SecretCommand::Rm { name: "DB".into() }, "")
            .0
            .expect_err("gone")
            .to_string();
        assert_eq!(msg, "No secret named \"DB\".");
        let msg = format!(
            "{:#}",
            secret_cmd(&at, set("bad-name"), "v").0.expect_err("name")
        );
        assert!(
            msg.contains("`bad-name` is not a valid secret name"),
            "{msg}"
        );
        let empty = store_at("secret-empty");
        let (r, out) = secret_cmd(&empty, SecretCommand::List, "");
        r.expect("list");
        assert_eq!(out, "");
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
        run(&file, &opts, &mut out, &mut err).await.expect("run");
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
            run(&file, &opts, &mut out, &mut err)
                .await
                .expect_err("key")
        );
        assert!(msg.contains("Can't open the secret store"), "{msg}");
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
        assert_eq!(crate::exit::code(&result), 2, "a file has problems");
        let msg = result.expect_err("bad").to_string();
        assert_eq!(msg, "2 of 4 files can't be used. See the problems above.");
        let missing = vec![PathBuf::from("gone.yaml")];
        let (result, _, _) = capture(Command::Validate { files: missing }).await;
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
