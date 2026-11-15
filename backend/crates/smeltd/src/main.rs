//! `smeltd` binary: CLI runner and API server in one executable.
//!
//! Modules: [`cli`] defines the arguments, [`logging`] sets up tracing, and
//! [`commands`] runs each subcommand.

mod cli;
mod commands;
mod logging;

use clap::Parser;

/// Parses the arguments, sets up logging, and dispatches the subcommand.
#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let cli = cli::Cli::parse();
    logging::init(cli.log_format);
    commands::dispatch(cli.command, &mut std::io::stdout()).await
}
