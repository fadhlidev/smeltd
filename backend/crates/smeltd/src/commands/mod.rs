//! Subcommand implementations. Each one writes its user-facing output to
//! `out` and problem reports to `err`, so tests can capture both instead of
//! reading process stdout/stderr.

mod bundle;
mod files;
#[cfg(feature = "import")]
mod import;
mod init;
mod preview;
mod run;
mod secret;
mod steps;
mod summary;
#[cfg(test)]
mod testing;
mod users;
mod validate;

use std::io::Read;
use std::io::Write;
use std::path::{Path, PathBuf};

use anyhow::Context;
use smeltd_core::Error;
use smeltd_engine::secrets::{Secrets, StoreLocation};

use crate::cli::{Command, ConnectionCommand, ValueArgs};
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
            values,
            json,
            timeout,
        } => {
            let opts = RunOptions::new(&values, store);
            let ctx_timeout = timeout.map(|t| t.0);
            run::run(&file, &opts, ctx_timeout, json, out, err).await
        }
        Command::Preview {
            file,
            node,
            port,
            errors,
            limit,
            format,
            values,
        } => {
            let opts = RunOptions::new(&values, store);
            let req = smeltd_engine::preview::PreviewRequest {
                node,
                port,
                errors,
                limit,
            };
            preview::run(&file, &opts, &req, format, out, err).await
        }
        Command::Connection(cmd) => {
            let (ConnectionCommand::Test { args, .. } | ConnectionCommand::Schema { args, .. }) =
                &cmd;
            let opts = RunOptions::new(args, store);
            crate::connection::run(cmd, &opts, out, err).await
        }
        Command::Secret(cmd) => secret::secret(cmd, store, input, out),
        Command::Bundle(cmd) => bundle::run(cmd, out),
        Command::User(cmd) => users::user(cmd, input, out),
        Command::Token(cmd) => users::token(cmd, out),
        Command::Validate { paths } => validate::validate(&files::expand(&paths)?, out, err),
        Command::Fmt { paths, check } => {
            crate::format::run(&files::expand(&paths)?, check, out, err)
        }
        Command::Init { dir } => init::init(&dir, out),
        #[cfg(feature = "import")]
        Command::Import {
            inputs,
            out: out_dir,
            dry_run,
            overwrite,
            json,
            max_files,
            max_bytes,
        } => import::import(
            &import::Options {
                inputs: &inputs,
                out_dir: &out_dir,
                dry_run,
                overwrite,
                json,
                limits: smeltd_import_pentaho::Limits {
                    max_files,
                    max_bytes,
                },
            },
            out,
            err,
        ),
        Command::List { what, json } => steps::list(what.into(), json, out),
        Command::Describe {
            type_id,
            kind,
            json,
        } => steps::describe(&type_id, kind.map(Into::into), json, out),
        Command::Completion { shell } => completion(shell, out),
        Command::Schema => validate::schema(out),
        Command::Serve {
            bind,
            project,
            git,
            runs_keep,
            runs_max_age_days,
            max_runs,
            max_queued_runs,
            scheduler,
            worker_token,
            worker,
            control_plane,
            worker_name,
            labels,
            slots,
            users,
            import_max_files,
            import_max_bytes,
        } => {
            let worker_token = worker_token.and_then(smeltd_server::workers::WorkerToken::new);
            if worker {
                let (Some(control_plane), Some(token)) = (control_plane, worker_token) else {
                    let msg = "--worker needs --control-plane and --worker-token.";
                    return Err(Failure::error(Exit::Invalid, msg));
                };
                let cfg = smeltd_server::workers::WorkerConfig {
                    control_plane,
                    token,
                    name: worker_name.unwrap_or_else(host_name),
                    labels,
                    slots,
                    project: project.clone(),
                    secrets: store.clone(),
                };
                return served(smeltd_server::serve_worker(cfg).await, &project, err);
            }
            let secrets = store.clone();
            let cfg = smeltd_server::ServerConfig {
                bind,
                secrets,
                project: project.clone(),
                git,
                retention: smeltd_server::runs::Retention {
                    keep: runs_keep,
                    max_age_days: runs_max_age_days,
                },
                limits: smeltd_server::runs::Limits {
                    concurrent: max_runs,
                    queued: max_queued_runs,
                },
                scheduler,
                worker_token,
                users: users::file(&users),
                import: smeltd_server::import::ImportLimits {
                    max_files: import_max_files,
                    max_bytes: import_max_bytes,
                },
            };
            served(smeltd_server::serve(cfg).await, &project, err)
        }
    }
}

/// How a server or worker ended: a project file it couldn't use is shown
/// with its problems and exits [`Exit::Invalid`], the same both ways.
fn served(r: Result<(), Error>, project: &Path, err: &mut impl Write) -> anyhow::Result<()> {
    match r {
        Err(Error::InvalidDefinition(ds)) => {
            let file = project.join(smeltd_spec::project::FILE);
            render::issues(&file, &ds, err)?;
            let msg = format!("{} can't be used: {}", file.display(), render::counts(&ds));
            Err(Failure::error(Exit::Invalid, msg))
        }
        other => Ok(other?),
    }
}

/// This machine's name for a worker that wasn't given one: `HOSTNAME`
/// (set in containers), else `/etc/hostname`, else `worker`.
fn host_name() -> String {
    std::env::var("HOSTNAME")
        .ok()
        .or_else(|| std::fs::read_to_string("/etc/hostname").ok())
        .map(|h| h.trim().to_owned())
        .filter(|h| !h.is_empty())
        .unwrap_or_else(|| "worker".to_owned())
}

/// Writes the completion script of `shell` for the whole command tree.
/// The script is built in memory first: `clap_complete` panics on a write
/// error (e.g. `| head` closing the pipe), we return it instead.
///
/// # Errors
/// Writing to `out` fails.
fn completion(shell: clap_complete::Shell, out: &mut impl Write) -> anyhow::Result<()> {
    let mut cmd = <crate::cli::Cli as clap::CommandFactory>::command();
    let mut script = Vec::new();
    clap_complete::generate(shell, &mut cmd, "smeltd", &mut script);
    out.write_all(&script)?;
    Ok(())
}

/// Where a run's `${...}` values come from, as given on the command line.
/// `run`, `preview` and `connection` share it.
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
    /// The options given by `args`, with the secret store at `store`.
    fn new(args: &ValueArgs, store: &StoreLocation) -> Self {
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::commands::testing::capture;

    /// Each shell gets a script naming every subcommand.
    #[tokio::test]
    async fn prints_completions() {
        for (shell, marker) in [
            (clap_complete::Shell::Bash, "_smeltd()"),
            (clap_complete::Shell::Zsh, "#compdef smeltd"),
            (clap_complete::Shell::Fish, "complete -c smeltd"),
        ] {
            let (r, out, _) = capture(Command::Completion { shell }).await;
            r.expect("completion");
            assert!(out.contains(marker), "{shell}");
            for sub in ["preview", "describe", "init"] {
                assert!(out.contains(sub), "{shell} lacks {sub}");
            }
        }
    }

    /// `serve` reports a broken project file with its line and exits 2; a
    /// missing project folder exits 1.
    #[tokio::test]
    async fn serve_checks_the_project() {
        // Own folder: the shared temp folder is other tests' project.
        let dir = std::env::temp_dir().join(format!("smeltd-cli-serve-{}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("dir");
        std::fs::write(dir.join("smeltd.yaml"), "nmae: x\n").expect("write");
        let serve = |project: PathBuf| Command::Serve {
            bind: "127.0.0.1:0".parse().expect("addr"),
            project,
            git: "git".into(),
            runs_keep: 1000,
            runs_max_age_days: 30,
            max_runs: 0,
            max_queued_runs: 100,
            scheduler: true,
            worker_token: None,
            worker: false,
            control_plane: None,
            worker_name: None,
            labels: Vec::new(),
            slots: 1,
            users: crate::cli::UsersArgs { users_file: None },
            import_max_files: 2_000,
            import_max_bytes: 268_435_456,
        };
        let (r, _, err) = capture(serve(dir.clone())).await;
        let e = r.expect_err("bad project file");
        assert_eq!(crate::exit::code(&Err(e)), 2);
        assert!(err.contains("smeltd.yaml:1:1"), "{err}");
        let (r, _, _) = capture(serve(dir.join("missing"))).await;
        let e = r.expect_err("missing folder");
        assert!(format!("{e:#}").contains("can't be opened"), "{e:#}");
        assert_eq!(crate::exit::code(&Err(e)), 1);
        // A worker needs its server and token; its project is checked too.
        let worker = |project: PathBuf, control_plane: Option<String>| Command::Serve {
            bind: "127.0.0.1:0".parse().expect("addr"),
            project,
            git: "git".into(),
            runs_keep: 1000,
            runs_max_age_days: 30,
            max_runs: 0,
            max_queued_runs: 100,
            scheduler: true,
            worker_token: Some("t".into()),
            worker: true,
            control_plane,
            worker_name: Some("w".into()),
            labels: vec!["a".into()],
            slots: 1,
            users: crate::cli::UsersArgs { users_file: None },
            import_max_files: 2_000,
            import_max_bytes: 268_435_456,
        };
        let (r, _, _) = capture(worker(dir.clone(), None)).await;
        let e = r.expect_err("no server");
        assert!(format!("{e:#}").contains("--control-plane"), "{e:#}");
        assert_eq!(crate::exit::code(&Err(e)), 2);
        let url = Some("http://127.0.0.1:9".to_owned());
        let (r, _, _) = capture(worker(dir.clone(), url)).await;
        assert_eq!(crate::exit::code(&r), 2, "bad project file");
    }

    /// The worker's default name is never empty.
    #[test]
    fn host_name_is_set() {
        assert!(!host_name().is_empty());
    }

    /// A closed output is an error, not a panic.
    #[test]
    fn completion_write_error() {
        /// Writer whose reader has gone away.
        struct Closed;
        impl Write for Closed {
            /// Always fails like a closed pipe.
            fn write(&mut self, _: &[u8]) -> std::io::Result<usize> {
                Err(std::io::ErrorKind::BrokenPipe.into())
            }
            /// Nothing buffered.
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        assert!(completion(clap_complete::Shell::Bash, &mut Closed).is_err());
    }
}
