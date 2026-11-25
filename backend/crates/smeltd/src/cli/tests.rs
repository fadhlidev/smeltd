//! Tests of the argument definitions.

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
        matches!(cli.command, Command::Run { file, values, json: false, timeout: None } if file.ends_with("a.pipeline.yaml") && values.params.is_empty())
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
        values: ValueArgs {
            params,
            env,
            project,
        },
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
    assert!(matches!(cli.command, Command::Validate { paths } if paths.len() == 2));
    assert!(parse(&["validate"]).is_err());
}

/// `fmt` needs files and takes `--check`.
#[test]
fn parses_fmt() {
    let cli = parse(&["fmt", "--check", "a.yaml"]).expect("parse");
    assert!(matches!(cli.command, Command::Fmt { paths, check: true } if paths.len() == 1));
    let cli = parse(&["fmt", "a.yaml", "b.yaml"]).expect("parse");
    assert!(matches!(cli.command, Command::Fmt { check: false, .. }));
    assert!(parse(&["fmt"]).is_err());
}

/// `run --timeout` reads a length of time; zero and junk are refused.
#[test]
fn parses_run_timeout() {
    let cli = parse(&["run", "a.yaml", "--timeout", "1m 30s"]).expect("parse");
    assert!(matches!(
        cli.command,
        Command::Run { timeout: Some(t), .. } if t.0 == std::time::Duration::from_secs(90)
    ));
    for bad in ["0", "0s", "soon"] {
        assert!(
            parse(&["run", "a.yaml", "--timeout", bad]).is_err(),
            "{bad}"
        );
    }
}

/// `run --json` asks for the full report.
#[test]
fn parses_run_json() {
    let cli = parse(&["run", "a.yaml", "--json"]).expect("parse");
    assert!(matches!(cli.command, Command::Run { json: true, .. }));
}

/// `preview` needs `--node`; limit 10 and table output by default; port,
/// errors, format and values are read.
#[test]
fn parses_preview() {
    let cli = parse(&["preview", "a.yaml", "--node", "n"]).expect("parse");
    assert!(matches!(
        cli.command,
        Command::Preview { node, port: None, errors: false, limit: 10, format: PreviewFormat::Table, .. } if node == "n"
    ));
    let cli = parse(&[
        "preview", "a.yaml", "--node", "n", "--port", "rest", "--errors", "--limit", "3",
        "--format", "csv", "-p", "A=1", "--env", "dev",
    ])
    .expect("parse");
    assert!(matches!(
        cli.command,
        Command::Preview { port: Some(p), errors: true, limit: 3, format: PreviewFormat::Csv, values, .. }
            if p == "rest" && values.params.len() == 1 && values.env.as_deref() == Some("dev")
    ));
    assert!(parse(&["preview", "a.yaml"]).is_err());
    assert!(parse(&["preview", "a.yaml", "--node", "n", "--limit", "-1"]).is_err());
}

/// `init` takes a folder; `list` and `describe` take nodes/tasks in either
/// number; `completion` takes a known shell.
#[test]
fn parses_discovery_commands() {
    assert!(matches!(
        parse(&["init", "p"]).expect("init").command,
        Command::Init { .. }
    ));
    assert!(parse(&["init"]).is_err());
    let cli = parse(&["list", "nodes"]).expect("list");
    assert!(matches!(
        cli.command,
        Command::List {
            what: StepKindArg::Nodes,
            json: false
        }
    ));
    let cli = parse(&["list", "task", "--json"]).expect("list");
    assert!(matches!(
        cli.command,
        Command::List {
            what: StepKindArg::Tasks,
            json: true
        }
    ));
    assert!(parse(&["list", "steps"]).is_err());
    let cli = parse(&["describe", "sort_rows", "--kind", "node"]).expect("describe");
    assert!(matches!(
        cli.command,
        Command::Describe { type_id, kind: Some(StepKindArg::Nodes), json: false } if type_id == "sort_rows"
    ));
    for shell in ["bash", "zsh", "fish"] {
        let cli = parse(&["completion", shell]).expect("completion");
        assert!(matches!(cli.command, Command::Completion { .. }));
    }
    assert!(parse(&["completion", "cmd"]).is_err());
}

/// Step kinds map to the engine's.
#[test]
fn maps_step_kinds() {
    use smeltd_engine::registry::StepKind;
    assert_eq!(StepKind::from(StepKindArg::Nodes), StepKind::Node);
    assert_eq!(StepKind::from(StepKindArg::Tasks), StepKind::Task);
}

/// `serve` falls back to localhost:8080 and rejects bad addresses.
/// Skips the default check when `SMELTD_BIND` is set in the environment.
#[test]
fn parses_serve() {
    let cli = parse(&["serve", "--bind", "0.0.0.0:9000"]).expect("parse");
    assert!(matches!(cli.command, Command::Serve { bind, .. } if bind.port() == 9000));
    let cli = parse(&["serve", "--git", "/opt/git"]).expect("parse");
    assert!(
        matches!(cli.command, Command::Serve { git, .. } if git == std::path::Path::new("/opt/git"))
    );
    let cli = parse(&["serve", "--project", "/srv/p"]).expect("parse");
    assert!(
        matches!(cli.command, Command::Serve { project, .. } if project == std::path::Path::new("/srv/p"))
    );
    if std::env::var_os("SMELTD_BIND").is_none() {
        let cli = parse(&["serve"]).expect("parse");
        assert!(
            matches!(cli.command, Command::Serve { bind, .. } if bind.to_string() == "127.0.0.1:8080")
        );
    }
    let cli = parse(&["serve", "--runs-keep", "5", "--runs-max-age-days", "0"]).expect("parse");
    assert!(matches!(
        cli.command,
        Command::Serve {
            runs_keep: 5,
            runs_max_age_days: 0,
            ..
        }
    ));
    assert!(parse(&["serve", "--runs-keep", "-1"]).is_err());
    let cli = parse(&["serve", "--max-runs", "2", "--max-queued-runs", "7"]).expect("parse");
    assert!(matches!(
        cli.command,
        Command::Serve {
            max_runs: 2,
            max_queued_runs: 7,
            ..
        }
    ));
    assert!(matches!(
        parse(&["serve"]).expect("parse").command,
        Command::Serve {
            scheduler: true,
            ..
        }
    ));
    let cli = parse(&["serve", "--scheduler", "false"]).expect("parse");
    assert!(matches!(
        cli.command,
        Command::Serve {
            scheduler: false,
            ..
        }
    ));
    assert!(parse(&["serve", "--scheduler", "maybe"]).is_err());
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
    assert!(matches!(cli.command, Command::Secret(SecretCommand::Set { name }) if name == "DB"));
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

/// `user` actions: `--role` defaults to editor and takes only known roles;
/// the users file comes from `--users-file`.
#[test]
fn parses_user() {
    use smeltd_server::auth::Role;
    let cli = parse(&["user", "add", "ana", "--users-file", "/u.json"]).expect("parse");
    assert!(matches!(
        cli.command,
        Command::User(UserCommand::Add { name, role: Role::Editor, users })
            if name == "ana" && users.users_file == Some(PathBuf::from("/u.json"))
    ));
    let cli = parse(&["user", "add", "ana", "--role", "admin"]).expect("parse");
    assert!(matches!(
        cli.command,
        Command::User(UserCommand::Add {
            role: Role::Admin,
            ..
        })
    ));
    assert!(parse(&["user", "add", "ana", "--role", "boss"]).is_err());
    assert!(matches!(
        parse(&["user", "role", "ana", "viewer"])
            .expect("parse")
            .command,
        Command::User(UserCommand::Role {
            role: Role::Viewer,
            ..
        })
    ));
    for args in [
        &["user", "passwd", "a"][..],
        &["user", "list"],
        &["user", "rm", "a"],
    ] {
        assert!(parse(args).is_ok(), "{args:?}");
    }
    assert!(parse(&["user", "add"]).is_err());
    assert!(parse(&["user", "passwd", "a", "secret"]).is_err());
}

/// `token` actions.
#[test]
fn parses_token() {
    let cli = parse(&["token", "add", "ana", "ci"]).expect("parse");
    assert!(
        matches!(cli.command, Command::Token(TokenCommand::Add { user, name, .. }) if user == "ana" && name == "ci")
    );
    let cli = parse(&["token", "list", "--user", "ana"]).expect("parse");
    assert!(
        matches!(cli.command, Command::Token(TokenCommand::List { user: Some(u), .. }) if u == "ana")
    );
    assert!(matches!(
        parse(&["token", "rm", "t1"]).expect("parse").command,
        Command::Token(TokenCommand::Rm { id, .. }) if id == "t1"
    ));
    assert!(parse(&["token", "add", "ana"]).is_err());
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
