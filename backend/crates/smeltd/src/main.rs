//! `smeltd` binary: CLI runner and API server in one executable.
//!
//! Modules: [`cli`] defines the arguments, [`logging`] sets up tracing,
//! [`commands`] runs each subcommand and [`render`] prints problems found in files.

mod cli;
mod commands;
mod logging;
mod render;

use clap::Parser;

/// Parses the arguments, sets up logging, and dispatches the subcommand.
#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let cli = cli::Cli::parse();
    logging::init(cli.log_format);
    commands::dispatch(cli.command, &mut std::io::stdout(), &mut std::io::stderr()).await
}
