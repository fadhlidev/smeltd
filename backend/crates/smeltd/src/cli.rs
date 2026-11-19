//! Command-line interface definition (clap derive). Only declarations here;
//! behaviour lives in [`crate::commands`].

use std::net::SocketAddr;
use std::path::PathBuf;

use clap::{Parser, Subcommand, ValueEnum};

/// Top-level arguments.
#[derive(Debug, Parser)]
#[command(
    name = "smeltd",
    version,
    about = "Smeltd ETL engine: run pipelines/workflows or serve the API"
)]
pub struct Cli {
    /// Log format: `pretty` for terminals, `json` for containers.
    #[arg(
        long,
        global = true,
        env = "SMELTD_LOG_FORMAT",
        value_enum,
        default_value_t = LogFormat::Pretty
    )]
    pub log_format: LogFormat,

    /// Log level: error, warn, info, debug or trace (one line per batch).
    /// Overrides `SMELTD_LOG`, which also takes per-node filters such as
    /// `info,[node{step=load}]=trace`.
    #[arg(long, global = true, value_enum, value_name = "LEVEL")]
    pub log_level: Option<LogLevel>,

    /// Local secret store file (default: `<config dir>/smeltd/secrets.json`).
    #[arg(long, global = true, env = "SMELTD_SECRETS_FILE", value_name = "FILE")]
    pub secrets_file: Option<PathBuf>,

    /// Master key file of the secret store (default:
    /// `<config dir>/smeltd/master.key`). `SMELTD_MASTER_KEY` (base64) wins.
    #[arg(
        long,
        global = true,
        env = "SMELTD_MASTER_KEY_FILE",
        value_name = "FILE"
    )]
    pub master_key_file: Option<PathBuf>,

    /// Subcommand to run.
    #[command(subcommand)]
    pub command: Command,
}

/// `smeltd secret` actions. Values are read from stdin so they stay out of
/// shell history and process lists.
#[derive(Debug, Subcommand)]
pub enum SecretCommand {
    /// Store a secret; its value is read from stdin (trailing newline dropped).
    Set {
        /// Secret name, used as `${secret:NAME}`.
        name: String,
    },
    /// Print a secret's value.
    Get {
        /// Secret name.
        name: String,
    },
    /// List stored secret names (never values).
    List,
    /// Delete a secret.
    Rm {
        /// Secret name.
        name: String,
    },
}

/// Where a `smeltd connection` action finds the connection and the values
/// of its `${...}` references: the same flags as `run`.
#[derive(Debug, clap::Args)]
pub struct ConnectionArgs {
    /// Value for `${NAME}`, as `NAME=VALUE`. Repeat for more.
    #[arg(short = 'p', long = "param", value_name = "NAME=VALUE", value_parser = parse_param)]
    pub params: Vec<(String, String)>,
    /// Environment to use: reads `<project>/env/<NAME>.yaml`.
    #[arg(short = 'e', long = "env", env = "SMELTD_ENV", value_name = "NAME")]
    pub env: Option<String>,
    /// Project folder holding `connections/<name>.yaml`.
    #[arg(long, env = "SMELTD_PROJECT", default_value = ".")]
    pub project: PathBuf,
}

/// `smeltd connection` actions on `<project>/connections/<name>.yaml`.
#[derive(Debug, Subcommand)]
pub enum ConnectionCommand {
    /// Connect and print the server version.
    Test {
        /// Connection name (its file name without `.yaml`).
        name: String,
        /// Project and values.
        #[command(flatten)]
        args: ConnectionArgs,
    },
    /// List every table and view with its columns, their database types
    /// and the smeltd type each is read as.
    Schema {
        /// Connection name (its file name without `.yaml`).
        name: String,
        /// Project and values.
        #[command(flatten)]
        args: ConnectionArgs,
    },
}

/// Output style of log lines on stderr.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum LogFormat {
    /// Human-readable, coloured.
    Pretty,
    /// One JSON object per line (log shippers).
    Json,
}

/// `--log-level` values.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum LogLevel {
    /// Failures only.
    Error,
    /// Failures and anything that looks wrong (e.g. cancelled nodes).
    Warn,
    /// Run and node summaries.
    Info,
    /// Detail for troubleshooting.
    Debug,
    /// One line per batch moved.
    Trace,
}

impl LogLevel {
    /// Filter directive for this level.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Error => "error",
            Self::Warn => "warn",
            Self::Info => "info",
            Self::Debug => "debug",
            Self::Trace => "trace",
        }
    }
}

/// Available subcommands.
#[derive(Debug, Subcommand)]
pub enum Command {
    /// Run a *.pipeline.yaml or *.workflow.yaml file.
    Run {
        /// Definition file to run.
        file: PathBuf,
        /// Value for `${NAME}`, as `NAME=VALUE`. Repeat for more. Wins over
        /// the environment file and process environment variables.
        #[arg(short = 'p', long = "param", value_name = "NAME=VALUE", value_parser = parse_param)]
        params: Vec<(String, String)>,
        /// Environment to use: reads `<project>/env/<NAME>.yaml`.
        #[arg(short = 'e', long = "env", env = "SMELTD_ENV", value_name = "NAME")]
        env: Option<String>,
        /// Project folder (`${project.dir}`, home of `env/`).
        #[arg(long, env = "SMELTD_PROJECT", default_value = ".")]
        project: PathBuf,
    },
    /// Validate definition files without running them.
    Validate {
        /// One or more definition files.
        #[arg(required = true)]
        files: Vec<PathBuf>,
    },
    /// Rewrite definition files in canonical form: stable key order,
    /// two-space indent, comments kept with their key.
    Fmt {
        /// One or more definition files.
        #[arg(required = true)]
        files: Vec<PathBuf>,
        /// Only report files that aren't formatted; exit 1 if any.
        #[arg(long)]
        check: bool,
    },
    /// Check a connection of the project, or list what it holds.
    #[command(subcommand)]
    Connection(ConnectionCommand),
    /// Manage the local encrypted secret store.
    #[command(subcommand)]
    Secret(SecretCommand),
    /// Print the JSON Schema of the definition file format (for editors and tooling).
    Schema,
    /// Start the HTTP API server (used by Smeltd Studio).
    Serve {
        /// Address to listen on.
        #[arg(long, env = "SMELTD_BIND", default_value = "127.0.0.1:8080")]
        bind: SocketAddr,
    },
}

/// Splits a `--param` value at its first `=`.
///
/// # Errors
/// A plain message when there is no `=` or the name is empty.
fn parse_param(s: &str) -> Result<(String, String), String> {
    match s.split_once('=') {
        Some((name, value)) if !name.trim().is_empty() => {
            Ok((name.trim().to_owned(), value.to_owned()))
        }
        _ => Err(format!("expected NAME=VALUE, got `{s}`")),
    }
}

#[cfg(test)]
mod tests {
    use clap::CommandFactory;

    use super::*;

    /// Parses an argv vector the way `main` does, but returns the error instead of exiting.
    fn parse(args: &[&str]) -> Result<Cli, clap::Error> {
        Cli::try_parse_from(std::iter::once("smeltd").chain(args.iter().copied()))
    }

    /// The clap definition itself is consistent (no conflicting args or ids).
    #[test]
    fn definition_is_valid() {
        Cli::command().debug_assert();
    }

    /// `run` takes exactly one file.
    #[test]
    fn parses_run() {
        let cli = parse(&["run", "a.pipeline.yaml"]).expect("parse");
        assert!(
            matches!(cli.command, Command::Run { file, params, .. } if file.ends_with("a.pipeline.yaml") && params.is_empty())
        );
        assert!(parse(&["run"]).is_err());
    }

    /// `--param` repeats and splits at the first `=`; `--env` and `--project`
    /// are read too.
    #[test]
    fn parses_run_values() {
        let cli = parse(&[
            "run",
            "a.yaml",
            "-p",
            "A=1",
            "--param",
            "B=x=y",
            "--param",
            "C=",
            "--env",
            "dev",
            "--project",
            "/proj",
        ])
        .expect("parse");
        let Command::Run {
            params,
            env,
            project,
            ..
        } = cli.command
        else {
            panic!("run");
        };
        let pairs: Vec<(&str, &str)> = params
            .iter()
            .map(|(a, b)| (a.as_str(), b.as_str()))
            .collect();
        assert_eq!(pairs, [("A", "1"), ("B", "x=y"), ("C", "")]);
        assert_eq!(env.as_deref(), Some("dev"));
        assert_eq!(project, PathBuf::from("/proj"));
        assert!(parse(&["run", "a.yaml", "-p", "novalue"]).is_err());
        assert!(parse(&["run", "a.yaml", "-p", "=1"]).is_err());
    }

    /// `validate` takes one or more files and rejects none.
    #[test]
    fn parses_validate() {
        let cli = parse(&["validate", "a.yaml", "b.yaml"]).expect("parse");
        assert!(matches!(cli.command, Command::Validate { files } if files.len() == 2));
        assert!(parse(&["validate"]).is_err());
    }

    /// `fmt` needs files and takes `--check`.
    #[test]
    fn parses_fmt() {
        let cli = parse(&["fmt", "--check", "a.yaml"]).expect("parse");
        assert!(matches!(cli.command, Command::Fmt { files, check: true } if files.len() == 1));
        let cli = parse(&["fmt", "a.yaml", "b.yaml"]).expect("parse");
        assert!(matches!(cli.command, Command::Fmt { check: false, .. }));
        assert!(parse(&["fmt"]).is_err());
    }

    /// `serve` falls back to localhost:8080 and rejects bad addresses.
    /// Skips the default check when `SMELTD_BIND` is set in the environment.
    #[test]
    fn parses_serve() {
        let cli = parse(&["serve", "--bind", "0.0.0.0:9000"]).expect("parse");
        assert!(matches!(cli.command, Command::Serve { bind } if bind.port() == 9000));
        if std::env::var_os("SMELTD_BIND").is_none() {
            let cli = parse(&["serve"]).expect("parse");
            assert!(
                matches!(cli.command, Command::Serve { bind } if bind.to_string() == "127.0.0.1:8080")
            );
        }
        assert!(parse(&["serve", "--bind", "not-an-addr"]).is_err());
    }

    /// `--log-format` is global and only accepts known values.
    #[test]
    fn parses_log_format() {
        let cli = parse(&["validate", "a.yaml", "--log-format", "json"]).expect("parse");
        assert_eq!(cli.log_format, LogFormat::Json);
        assert!(parse(&["--log-format", "xml", "validate", "a.yaml"]).is_err());
    }

    /// `schema` takes no arguments.
    #[test]
    fn parses_schema() {
        assert!(matches!(
            parse(&["schema"]).expect("parse").command,
            Command::Schema
        ));
        assert!(parse(&["schema", "x"]).is_err());
    }

    /// `secret` actions and the global store flags.
    #[test]
    fn parses_secret() {
        let cli = parse(&["secret", "set", "DB", "--secrets-file", "/s.json"]).expect("parse");
        assert!(
            matches!(cli.command, Command::Secret(SecretCommand::Set { name }) if name == "DB")
        );
        assert_eq!(cli.secrets_file, Some(PathBuf::from("/s.json")));
        let cli = parse(&["--master-key-file", "/k", "secret", "list"]).expect("parse");
        assert!(matches!(cli.command, Command::Secret(SecretCommand::List)));
        assert_eq!(cli.master_key_file, Some(PathBuf::from("/k")));
        assert!(matches!(
            parse(&["secret", "get", "A"]).expect("parse").command,
            Command::Secret(SecretCommand::Get { .. })
        ));
        assert!(matches!(
            parse(&["secret", "rm", "A"]).expect("parse").command,
            Command::Secret(SecretCommand::Rm { .. })
        ));
        assert!(parse(&["secret", "set"]).is_err());
        assert!(parse(&["secret", "set", "A", "value"]).is_err());
    }

    /// `--log-level` is global and only takes known levels.
    #[test]
    fn parses_log_level() {
        let cli = parse(&["run", "x.yaml", "--log-level", "trace"]).expect("parse");
        assert_eq!(cli.log_level, Some(LogLevel::Trace));
        assert_eq!(parse(&["schema"]).expect("parse").log_level, None);
        assert!(parse(&["--log-level", "loud", "schema"]).is_err());
        let words: Vec<_> = LogLevel::value_variants()
            .iter()
            .map(|l| l.as_str())
            .collect();
        assert_eq!(words, ["error", "warn", "info", "debug", "trace"]);
    }

    /// No subcommand is an error rather than a silent no-op.
    #[test]
    fn requires_subcommand() {
        assert!(parse(&[]).is_err());
    }
}
