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

    /// Subcommand to run.
    #[command(subcommand)]
    pub command: Command,
}

/// Output style of log lines on stderr.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum LogFormat {
    /// Human-readable, coloured.
    Pretty,
    /// One JSON object per line (log shippers).
    Json,
}

/// Available subcommands.
#[derive(Debug, Subcommand)]
pub enum Command {
    /// Run a *.pipeline.yaml or *.workflow.yaml file.
    Run {
        /// Definition file to run.
        file: PathBuf,
    },
    /// Validate definition files without running them.
    Validate {
        /// One or more definition files.
        #[arg(required = true)]
        files: Vec<PathBuf>,
    },
    /// Print the JSON Schema of the definition file format (for editors and tooling).
    Schema,
    /// Start the HTTP API server (used by Smeltd Studio).
    Serve {
        /// Address to listen on.
        #[arg(long, env = "SMELTD_BIND", default_value = "127.0.0.1:8080")]
        bind: SocketAddr,
    },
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
        assert!(matches!(cli.command, Command::Run { file } if file.ends_with("a.pipeline.yaml")));
        assert!(parse(&["run"]).is_err());
    }

    /// `validate` takes one or more files and rejects none.
    #[test]
    fn parses_validate() {
        let cli = parse(&["validate", "a.yaml", "b.yaml"]).expect("parse");
        assert!(matches!(cli.command, Command::Validate { files } if files.len() == 2));
        assert!(parse(&["validate"]).is_err());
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

    /// No subcommand is an error rather than a silent no-op.
    #[test]
    fn requires_subcommand() {
        assert!(parse(&[]).is_err());
    }
}
