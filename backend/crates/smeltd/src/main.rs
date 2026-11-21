//! `smeltd` binary: CLI runner and API server in one executable.
//!
//! Modules: [`cli`] defines the arguments, [`logging`] sets up tracing,
//! [`commands`] runs each subcommand, [`connection`] implements
//! `smeltd connection`, [`format`] implements `smeltd fmt`,
//! [`render`] prints problems found in files
//! and [`exit`] picks the process exit code.

mod cli;
mod commands;
mod connection;
mod exit;
mod format;
mod logging;
mod render;

use clap::Parser;

/// Allocator for static (musl) builds. musl's malloc serialises on one lock
/// and made CSV → filter → CSV about 1.7x slower than the glibc build; glibc
/// builds keep the system allocator (see `docs/benchmarks.md`).
#[cfg(target_env = "musl")]
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

/// Parses the arguments, sets up logging, dispatches the subcommand, and
/// exits with the code from [`exit::code`] (bad arguments exit 2 via clap).
#[tokio::main]
async fn main() -> std::process::ExitCode {
    let cli = cli::Cli::parse();
    logging::init(cli.log_format, cli.log_level);
    let mut store = smeltd_engine::secrets::StoreLocation::from_env();
    if let Some(file) = cli.secrets_file {
        store.file = file;
    }
    if let Some(file) = cli.master_key_file {
        store.key_file = file;
    }
    let result = commands::dispatch(
        cli.command,
        &store,
        &mut std::io::stdin().lock(),
        &mut std::io::stdout(),
        &mut std::io::stderr(),
    )
    .await;
    if let Err(e) = &result {
        eprintln!("Error: {e:#}");
    }
    std::process::ExitCode::from(exit::code(&result))
}
