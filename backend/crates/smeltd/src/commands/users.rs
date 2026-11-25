//! `smeltd user` and `smeltd token`: the users file a server signs people
//! in with. Changes take effect on a running server at once (it reads the
//! file again when it changes).

use std::io::{Read, Write};
use std::path::{Path, PathBuf};

use anyhow::Context;
use smeltd_server::auth::{Accounts, default_file};

use crate::cli::{TokenCommand, UserCommand, UsersArgs};

/// The users file `args` points at, else the default one.
pub(super) fn file(args: &UsersArgs) -> PathBuf {
    args.users_file.clone().unwrap_or_else(default_file)
}

/// Opens the users file at `path`, applies `change`, and saves it.
fn change<T>(
    path: &Path,
    change: impl FnOnce(&mut Accounts) -> Result<T, smeltd_server::auth::AccountsError>,
) -> anyhow::Result<T> {
    let mut accounts = Accounts::open(path)?;
    let out = change(&mut accounts)?;
    accounts.save(path)?;
    Ok(out)
}

/// Reads a password from `input`, dropping one trailing newline.
fn password(input: &mut impl Read) -> anyhow::Result<String> {
    let mut text = String::new();
    input
        .read_to_string(&mut text)
        .context("Can't read the password from stdin")?;
    let trimmed = text
        .strip_suffix('\n')
        .map_or(text.as_str(), |v| v.strip_suffix('\r').unwrap_or(v));
    Ok(trimmed.to_owned())
}

/// Runs one `smeltd user` action; passwords come from `input`.
///
/// # Errors
/// Unknown or taken name, short password, the last admin, or a file problem.
pub(super) fn user(
    cmd: UserCommand,
    input: &mut impl Read,
    out: &mut impl Write,
) -> anyhow::Result<()> {
    match cmd {
        UserCommand::Add { name, role, users } => {
            let path = file(&users);
            let pass = password(input)?;
            let role = change(&path, |a| {
                a.add_user(&name, &pass, role)?;
                Ok(a.user(&name).map(|u| u.role))
            })?;
            let role = role.map(|r| r.to_string()).unwrap_or_default();
            writeln!(out, "added {name} ({role}) to {}", path.display())?;
        }
        UserCommand::Passwd { name, users } => {
            let pass = password(input)?;
            change(&file(&users), |a| a.set_password(&name, &pass))?;
            writeln!(out, "new password for {name}")?;
        }
        UserCommand::Role { name, role, users } => {
            change(&file(&users), |a| a.set_role(&name, role))?;
            writeln!(out, "{name} is now {role}")?;
        }
        UserCommand::List { users } => {
            for u in Accounts::open(&file(&users))?.users() {
                writeln!(out, "{}\t{}\t{}", u.name, u.role, u.created)?;
            }
        }
        UserCommand::Rm { name, users } => {
            change(&file(&users), |a| a.remove_user(&name))?;
            writeln!(out, "removed {name}")?;
        }
    }
    Ok(())
}

/// Runs one `smeltd token` action. `add` prints the token itself, which
/// can't be shown again.
///
/// # Errors
/// Unknown user or token, empty name, or a file problem.
pub(super) fn token(cmd: TokenCommand, out: &mut impl Write) -> anyhow::Result<()> {
    match cmd {
        TokenCommand::Add { user, name, users } => {
            let (made, secret) = change(&file(&users), |a| a.add_token(&user, &name))?;
            writeln!(out, "{secret}")?;
            writeln!(
                out,
                "# id {}: shown only now; send it as \"Authorization: Bearer <token>\"",
                made.id
            )?;
        }
        TokenCommand::List { user, users } => {
            let accounts = Accounts::open(&file(&users))?;
            for t in accounts.tokens(user.as_deref()) {
                writeln!(out, "{}\t{}\t{}\t{}", t.id, t.user, t.name, t.created)?;
            }
        }
        TokenCommand::Rm { id, users } => {
            change(&file(&users), |a| a.remove_token(&id, None))?;
            writeln!(out, "removed {id}")?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use smeltd_server::auth::Role;

    use super::*;

    /// A users file in a fresh folder.
    fn at(name: &str) -> UsersArgs {
        let dir =
            std::env::temp_dir().join(format!("smeltd-cli-users-{}-{name}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        UsersArgs {
            users_file: Some(dir.join("users.json")),
        }
    }

    /// Runs `user` with `stdin`, returning its result and output.
    fn run_user(cmd: UserCommand, stdin: &str) -> (anyhow::Result<()>, String) {
        let mut out = Vec::new();
        let r = user(cmd, &mut stdin.as_bytes(), &mut out);
        (r, String::from_utf8(out).expect("utf8"))
    }

    /// Runs `token`, returning its result and output.
    fn run_token(cmd: TokenCommand) -> (anyhow::Result<()>, String) {
        let mut out = Vec::new();
        let r = token(cmd, &mut out);
        (r, String::from_utf8(out).expect("utf8"))
    }

    /// add / list / role / passwd / rm, with the password from stdin and
    /// never in the file or the output.
    #[test]
    fn users_round_trip() {
        let users = at("round");
        let add = |name: &str, role| UserCommand::Add {
            name: name.into(),
            role,
            users: users.clone(),
        };
        let (r, out) = run_user(add("ana", Role::Viewer), "correct horse\r\n");
        r.expect("add");
        assert!(out.starts_with("added ana (admin) to "), "{out}");
        run_user(add("bob", Role::Viewer), "bob password\n")
            .0
            .expect("bob");
        let text = std::fs::read_to_string(file(&users)).expect("file");
        assert!(!text.contains("correct horse") && !out.contains("correct horse"));
        let accounts = Accounts::open(&file(&users)).expect("open");
        assert!(accounts.check_password("ana", "correct horse").is_some());

        let (r, out) = run_user(
            UserCommand::List {
                users: users.clone(),
            },
            "",
        );
        r.expect("list");
        let names: Vec<_> = out
            .lines()
            .map(|l| l.split('\t').take(2).collect::<Vec<_>>())
            .collect();
        assert_eq!(names, [vec!["ana", "admin"], vec!["bob", "viewer"]]);

        let role = UserCommand::Role {
            name: "bob".into(),
            role: Role::Editor,
            users: users.clone(),
        };
        assert_eq!(run_user(role, "").1, "bob is now editor\n");
        let passwd = UserCommand::Passwd {
            name: "bob".into(),
            users: users.clone(),
        };
        assert_eq!(
            run_user(passwd, "new password\n").1,
            "new password for bob\n"
        );
        let accounts = Accounts::open(&file(&users)).expect("open");
        assert!(accounts.check_password("bob", "new password").is_some());

        let rm = |name: &str| UserCommand::Rm {
            name: name.into(),
            users: users.clone(),
        };
        let e = run_user(rm("ana"), "").0.expect_err("last admin");
        assert!(e.to_string().contains("last admin"), "{e}");
        assert_eq!(run_user(rm("bob"), "").1, "removed bob\n");
        let e = run_user(add("eve", Role::Editor), "short")
            .0
            .expect_err("short");
        assert!(e.to_string().contains("at least"), "{e}");
    }

    /// Tokens are printed once, listed without the token, and removed by id.
    #[test]
    fn tokens_round_trip() {
        let users = at("tokens");
        let add = UserCommand::Add {
            name: "ana".into(),
            role: Role::Admin,
            users: users.clone(),
        };
        run_user(add, "correct horse").0.expect("ana");
        let (r, out) = run_token(TokenCommand::Add {
            user: "ana".into(),
            name: "ci".into(),
            users: users.clone(),
        });
        r.expect("token");
        let secret = out.lines().next().expect("token line");
        assert!(secret.starts_with("smeltd_"), "{out}");
        let accounts = Accounts::open(&file(&users)).expect("open");
        assert_eq!(accounts.token(secret).map(|t| t.user.as_str()), Some("ana"));
        let id = accounts.tokens(None)[0].id.clone();

        let (r, out) = run_token(TokenCommand::List {
            user: Some("ana".into()),
            users: users.clone(),
        });
        r.expect("list");
        assert!(out.starts_with(&format!("{id}\tana\tci\t")), "{out}");
        assert!(!out.contains(secret));

        let rm = |id: &str| TokenCommand::Rm {
            id: id.into(),
            users: users.clone(),
        };
        assert_eq!(run_token(rm(&id)).1, format!("removed {id}\n"));
        assert!(run_token(rm(&id)).0.is_err());
        let e = run_token(TokenCommand::Add {
            user: "zed".into(),
            name: "x".into(),
            users,
        })
        .0
        .expect_err("no user");
        assert!(e.to_string().contains("zed"), "{e}");
    }

    /// Without `--users-file` the default file is used.
    #[test]
    fn default_users_file() {
        assert_eq!(file(&UsersArgs { users_file: None }), default_file());
    }
}
