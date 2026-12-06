//! Command-line interface definition (clap derive). Only declarations here;
//! behaviour lives in [`crate::commands`].

use std::net::SocketAddr;
use std::path::PathBuf;

use clap::{Parser, Subcommand, ValueEnum};
use smeltd_spec::timing::Span;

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

/// `smeltd bundle` actions: export, inspect, and import versioned project bundles.
#[derive(Debug, Subcommand)]
pub enum BundleCommand {
    /// Package a project folder into a verified ZIP bundle (excluding secrets).
    Export {
        /// Source project directory (defaults to current folder).
        #[arg(default_value = ".")]
        project: PathBuf,
        /// Output `.zip` bundle file path.
        #[arg(short, long, value_name = "FILE")]
        output: PathBuf,
        /// Bundle version label (default `0.1.0`).
        #[arg(long, default_value = "0.1.0")]
        version: String,
    },
    /// Verify checksums and print the manifest of a project bundle.
    Inspect {
        /// Bundle `.zip` file path.
        bundle: PathBuf,
        /// Print the manifest as JSON.
        #[arg(long)]
        json: bool,
    },
    /// Verify and extract a project bundle into a target directory.
    Import {
        /// Bundle `.zip` file path.
        bundle: PathBuf,
        /// Target project directory.
        #[arg(short, long, default_value = ".")]
        target: PathBuf,
        /// Optional environment stage whose overrides are applied into `env/<stage>.yaml`.
        #[arg(long)]
        env: Option<String>,
        /// Overwrite existing files in the target directory.
        #[arg(long)]
        overwrite: bool,
        /// Verify and show what would be imported without writing files.
        #[arg(long)]
        dry_run: bool,
    },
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

/// Where the users file is: `user`, `token` and `serve` share it.
#[derive(Debug, Clone, clap::Args)]
pub struct UsersArgs {
    /// Users file of the server (default: `<config dir>/smeltd/users.json`).
    /// While it holds no user, the server asks no one to sign in.
    #[arg(long, env = "SMELTD_USERS_FILE", value_name = "FILE")]
    pub users_file: Option<PathBuf>,
}

/// `smeltd user` actions. Passwords are read from stdin so they stay out
/// of shell history and process lists.
#[derive(Debug, Subcommand)]
pub enum UserCommand {
    /// Add a user; the password is read from stdin. The first user is
    /// always an admin, and from then on the server asks to sign in.
    Add {
        /// User name: letters, digits, `_`, `-`, `.` or `@`.
        name: String,
        /// What they may do: viewer, editor or admin.
        #[arg(long, default_value = "editor")]
        role: smeltd_server::auth::Role,
        /// Where the users file is.
        #[command(flatten)]
        users: UsersArgs,
    },
    /// Give a user a new password, read from stdin; it signs them out.
    Passwd {
        /// User name.
        name: String,
        /// Where the users file is.
        #[command(flatten)]
        users: UsersArgs,
    },
    /// Give a user another role.
    Role {
        /// User name.
        name: String,
        /// viewer, editor or admin.
        role: smeltd_server::auth::Role,
        /// Where the users file is.
        #[command(flatten)]
        users: UsersArgs,
    },
    /// List users with their roles.
    List {
        /// Where the users file is.
        #[command(flatten)]
        users: UsersArgs,
    },
    /// Remove a user and their API tokens.
    Rm {
        /// User name.
        name: String,
        /// Where the users file is.
        #[command(flatten)]
        users: UsersArgs,
    },
}

/// `smeltd token` actions: API tokens for scripts and CI.
#[derive(Debug, Subcommand)]
pub enum TokenCommand {
    /// Make an API token acting as a user and print it (only this once).
    Add {
        /// User it acts as.
        user: String,
        /// What it is for, e.g. `ci-nightly`.
        name: String,
        /// Where the users file is.
        #[command(flatten)]
        users: UsersArgs,
    },
    /// List API tokens (never the tokens themselves).
    List {
        /// Only this user's tokens.
        #[arg(long)]
        user: Option<String>,
        /// Where the users file is.
        #[command(flatten)]
        users: UsersArgs,
    },
    /// Remove an API token by its id.
    Rm {
        /// Token id, as listed.
        id: String,
        /// Where the users file is.
        #[command(flatten)]
        users: UsersArgs,
    },
}

/// Where the values of `${...}` references come from: `run`, `preview` and
/// `smeltd connection` share these flags.
#[derive(Debug, clap::Args)]
pub struct ValueArgs {
    /// Value for `${NAME}`, as `NAME=VALUE`. Repeat for more.
    #[arg(short = 'p', long = "param", value_name = "NAME=VALUE", value_parser = parse_param)]
    pub params: Vec<(String, String)>,
    /// Environment to use: reads `<project>/env/<NAME>.yaml`.
    #[arg(short = 'e', long = "env", env = "SMELTD_ENV", value_name = "NAME")]
    pub env: Option<String>,
    /// Project folder (`${project.dir}`, home of `env/` and `connections/`).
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
        args: ValueArgs,
    },
    /// List every table and view with its columns, their database types
    /// and the smeltd type each is read as.
    Schema {
        /// Connection name (its file name without `.yaml`).
        name: String,
        /// Project and values.
        #[command(flatten)]
        args: ValueArgs,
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

/// Output format of `smeltd preview`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum PreviewFormat {
    /// Aligned text table.
    Table,
    /// One JSON array of objects.
    Json,
    /// CSV with a header line.
    Csv,
}

/// Node or task, as typed on the command line (`nodes`/`node`, `tasks`/`task`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum StepKindArg {
    /// Pipeline nodes.
    #[value(alias = "node")]
    Nodes,
    /// Workflow tasks.
    #[value(alias = "task")]
    Tasks,
}

impl From<StepKindArg> for smeltd_engine::registry::StepKind {
    /// The engine's name for the same kind.
    fn from(k: StepKindArg) -> Self {
        match k {
            StepKindArg::Nodes => Self::Node,
            StepKindArg::Tasks => Self::Task,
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
        /// Values, environment and project. `--param` wins over the
        /// environment file and process environment variables.
        #[command(flatten)]
        values: ValueArgs,
        /// Print the full run report as JSON instead of a summary table.
        #[arg(long)]
        json: bool,
        /// Stop the run once it has taken this long (`30s`, `10m`, `1h 30m`
        /// or seconds) and exit 124; wins over the file's own `timeout`.
        #[arg(long, value_name = "LENGTH", value_parser = parse_timeout)]
        timeout: Option<Span>,
    },
    /// Validate definition files without running them. Folders are searched
    /// for *.pipeline.yaml and *.workflow.yaml files, subfolders included.
    Validate {
        /// Definition files or folders.
        #[arg(required = true, value_name = "PATH")]
        paths: Vec<PathBuf>,
    },
    /// Show the first records a node of a pipeline sends. Only that node and
    /// the nodes feeding it run, so nothing is written downstream.
    Preview {
        /// Pipeline file.
        file: PathBuf,
        /// Id of the node to show.
        #[arg(long, value_name = "ID")]
        node: String,
        /// Output port, for nodes with several outputs.
        #[arg(long, value_name = "NAME")]
        port: Option<String>,
        /// Show the records the node rejects (with the error fields) instead.
        #[arg(long)]
        errors: bool,
        /// Most records to show.
        #[arg(long, default_value_t = 10, value_name = "N")]
        limit: usize,
        /// Output format on stdout.
        #[arg(long, value_enum, default_value_t = PreviewFormat::Table)]
        format: PreviewFormat,
        /// Values, environment and project.
        #[command(flatten)]
        values: ValueArgs,
    },
    /// Convert .ktr (pipeline) and .kjb (workflow) files into Smeltd
    /// definition files and print what changed. Takes files, ZIP archives,
    /// repository .xml exports and folders (searched for .ktr/.kjb). Tasks
    /// that run another file point at its converted file when it is part
    /// of the import. Steps with no counterpart become `dummy`
    /// placeholders. Exit 2 when something needs a look.
    #[cfg(feature = "import")]
    Import {
        /// Files, archives, exports or folders to convert.
        #[arg(value_name = "PATH", required = true)]
        inputs: Vec<PathBuf>,
        /// Folder the converted files go to.
        #[arg(long, default_value = ".", value_name = "DIR")]
        out: PathBuf,
        /// Only show what would be written.
        #[arg(long)]
        dry_run: bool,
        /// Replace files that already exist.
        #[arg(long)]
        overwrite: bool,
        /// Print the files and the report as JSON.
        #[arg(long)]
        json: bool,
        /// Most definition files one import may hold (archives unpacked).
        #[arg(
            long,
            env = "SMELTD_IMPORT_MAX_FILES",
            default_value_t = 2_000,
            value_name = "N"
        )]
        max_files: usize,
        /// Most bytes one import may read (archives unpacked).
        #[arg(
            long,
            env = "SMELTD_IMPORT_MAX_BYTES",
            default_value_t = 268_435_456,
            value_name = "BYTES"
        )]
        max_bytes: u64,
    },
    /// Create a new project folder: `smeltd.yaml`, `pipelines/`,
    /// `workflows/`, `connections/` and `env/`, with a runnable example.
    Init {
        /// Folder to create (or an empty existing one).
        dir: PathBuf,
    },
    /// List the node or task types this build knows.
    List {
        /// What to list.
        #[arg(value_enum)]
        what: StepKindArg,
        /// Print JSON (type and summary per entry).
        #[arg(long)]
        json: bool,
    },
    /// Explain a node or task type: what it does, its settings and an example.
    Describe {
        /// Type id, e.g. `generate_records`.
        #[arg(value_name = "TYPE")]
        type_id: String,
        /// Look only among nodes or tasks (some ids are both).
        #[arg(long, value_enum)]
        kind: Option<StepKindArg>,
        /// Print JSON, including the JSON Schema of the settings.
        #[arg(long)]
        json: bool,
    },
    /// Print a shell completion script, e.g.
    /// `smeltd completion bash > ~/.local/share/bash-completion/completions/smeltd`.
    Completion {
        /// Shell to complete in.
        #[arg(value_enum)]
        shell: clap_complete::Shell,
    },
    /// Rewrite definition files in canonical form: stable key order,
    /// two-space indent, comments kept with their key. Folders are searched
    /// like in `validate`.
    Fmt {
        /// Definition files or folders.
        #[arg(required = true, value_name = "PATH")]
        paths: Vec<PathBuf>,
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
    /// Manage the users who sign in to the server.
    #[command(subcommand)]
    User(UserCommand),
    /// Manage API tokens for scripts and CI.
    #[command(subcommand)]
    Token(TokenCommand),
    /// Print the JSON Schema of the definition file format (for editors and tooling).
    Schema,
    /// Start the HTTP API server (used by Smeltd Studio).
    Serve {
        /// Address to listen on.
        #[arg(long, env = "SMELTD_BIND", default_value = "127.0.0.1:8080")]
        bind: SocketAddr,
        /// Project folder to serve (`smeltd.yaml`, `pipelines/`,
        /// `workflows/`, `connections/`, `env/`).
        #[arg(long, env = "SMELTD_PROJECT", default_value = ".")]
        project: PathBuf,
        /// Git binary for commit, pull, push and branch switching from
        /// Studio. Without it those answer 501; reads still work.
        #[arg(long, env = "SMELTD_GIT", default_value = "git")]
        git: PathBuf,
        /// Finished runs kept in the project's `.smeltd/runs/` history;
        /// older ones are deleted.
        #[arg(long, env = "SMELTD_RUNS_KEEP", default_value_t = 1000)]
        runs_keep: usize,
        /// Finished runs older than this many days are deleted (0 = keep
        /// them however old).
        #[arg(long, env = "SMELTD_RUNS_MAX_AGE_DAYS", default_value_t = 30)]
        runs_max_age_days: u32,
        /// Runs going at the same time; more wait in a queue (0 = no limit).
        #[arg(long, env = "SMELTD_MAX_RUNS", default_value_t = 0)]
        max_runs: usize,
        /// Runs that may wait for a free slot; past it new runs are
        /// refused with 429.
        #[arg(long, env = "SMELTD_MAX_QUEUED_RUNS", default_value_t = 100)]
        max_queued_runs: usize,
        /// Start the runs of `schedules/*.yaml` on their cron patterns;
        /// `false` serves the API only (e.g. a second replica).
        #[arg(long, env = "SMELTD_SCHEDULER", default_value_t = true, action = clap::ArgAction::Set)]
        scheduler: bool,
        /// Token workers send to join this server, or that this worker
        /// sends to its server. Without it a server takes no workers.
        #[arg(long, env = "SMELTD_WORKER_TOKEN", hide_env_values = true)]
        worker_token: Option<String>,
        /// Work for the server at `--control-plane` instead of serving the
        /// API: take its runs whose labels this worker has and run them.
        #[arg(long, requires_all = ["control_plane", "worker_token"])]
        worker: bool,
        /// Server a worker joins, e.g. `http://smeltd:8080`.
        #[arg(long, env = "SMELTD_CONTROL_PLANE", value_name = "URL")]
        control_plane: Option<String>,
        /// Name the worker shows in Studio (default: the host name).
        #[arg(long, env = "SMELTD_WORKER_NAME")]
        worker_name: Option<String>,
        /// Labels the worker has, comma separated; it takes runs whose
        /// labels are all among them.
        #[arg(long, env = "SMELTD_WORKER_LABELS", value_delimiter = ',')]
        labels: Vec<String>,
        /// Runs the worker takes at the same time.
        #[arg(long, env = "SMELTD_WORKER_SLOTS", default_value_t = 1)]
        slots: usize,
        /// Most definition files one import upload may hold (archives
        /// unpacked).
        #[arg(
            long = "import-max-files",
            env = "SMELTD_IMPORT_MAX_FILES",
            default_value_t = 2_000,
            value_name = "N"
        )]
        import_max_files: usize,
        /// Most bytes one import upload may hold (archives unpacked).
        #[arg(
            long = "import-max-bytes",
            env = "SMELTD_IMPORT_MAX_BYTES",
            default_value_t = 268_435_456,
            value_name = "BYTES"
        )]
        import_max_bytes: u64,
        /// Where the users file is.
        #[command(flatten)]
        users: UsersArgs,
    },
    /// Export, inspect, or import versioned project bundles.
    #[command(subcommand)]
    Bundle(BundleCommand),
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

/// Reads `--timeout`: a length of time longer than 0.
fn parse_timeout(s: &str) -> Result<Span, String> {
    let t: Span = s.parse()?;
    if t.0.is_zero() {
        return Err("the timeout must be longer than 0".to_owned());
    }
    Ok(t)
}

#[cfg(test)]
mod tests;
