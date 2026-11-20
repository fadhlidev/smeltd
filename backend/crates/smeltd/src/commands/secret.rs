//! `smeltd secret`: the local encrypted secret store.

use std::io::{Read, Write};

use anyhow::Context;
use smeltd_engine::secrets::StoreLocation;

use crate::cli::SecretCommand;

/// Runs one `smeltd secret` action on the store at `at`. `set` reads the
/// value from `input` and drops one trailing newline; `get` prints the value;
/// `list` prints names only.
///
/// # Errors
/// Unknown name (`get`, `rm`), invalid name, or a store/key problem.
pub(super) fn secret(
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::commands::testing::{secret_cmd, store_at};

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
}
