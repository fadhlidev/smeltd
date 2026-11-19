//! Opening one connection of the project outside a run, for the
//! `smeltd connection` commands: the file read and its `${...}`
//! references filled in exactly as a run would.

use std::collections::BTreeMap;

use serde_json::Value;
use smeltd_core::{Diagnostic, Diagnostics, KeyPath};
use smeltd_spec::vars::{BUILTINS, Ref};

use super::RunContext;
use crate::connections::resolve::{self, At};
use crate::connections::{Connection, Database};

/// A connection opened outside a run, plus the secret values put into it
/// so messages can hide them.
pub struct OpenedConnection {
    /// The database, not connected yet.
    pub database: Database,
    /// Secret values used, longest first.
    secrets: Vec<String>,
}

impl std::fmt::Debug for OpenedConnection {
    /// Shows the database and how many secrets were used, never their values.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OpenedConnection")
            .field("database", &self.database)
            .field("secrets", &self.secrets.len())
            .finish()
    }
}

impl OpenedConnection {
    /// `d` with every secret value of the connection replaced by `***`.
    pub fn hide(&self, d: Diagnostic) -> Diagnostic {
        mask(&self.secrets, d)
    }
}

/// `d` with every value of `secrets` in its summary and detail replaced
/// by `***`.
fn mask(secrets: &[String], mut d: Diagnostic) -> Diagnostic {
    d.summary = hide(secrets, &d.summary);
    d.detail = d.detail.map(|t| hide(secrets, &t));
    d
}

/// `text` with every value of `secrets` replaced by `***`.
fn hide(secrets: &[String], text: &str) -> String {
    secrets
        .iter()
        .fold(text.to_owned(), |t, s| t.replace(s.as_str(), "***"))
}

impl RunContext {
    /// Reads `<project>/connections/<name>.yaml`, fills in its references
    /// from this context and opens a pool for it. Nothing connects yet.
    ///
    /// # Errors
    /// No project folder, a missing or bad file, a reference without a
    /// value, or keys that don't fit the database type; secret values are
    /// hidden.
    pub fn open_connection(&self, name: &str) -> Result<OpenedConnection, Diagnostics> {
        let mut secrets = Vec::new();
        let mut lookup = |r: Ref<'_>| match r {
            Ref::Var(n) if BUILTINS.contains(&n) => self.builtin(n, name),
            Ref::Var(n) => self.given(n),
            Ref::Secret(n) => {
                let v = self.secrets.get(n).ok()??;
                if !v.is_empty() && !secrets.contains(&v) {
                    secrets.push(v.clone());
                }
                Some(Value::String(v))
            }
        };
        let mut config = BTreeMap::from([(resolve::KEY.to_owned(), Value::String(name.into()))]);
        let at = At {
            id: name,
            what: "Connection",
            path: KeyPath::root(),
        };
        let mut problems = Diagnostics::new();
        let dir = self.project_dir.as_deref();
        resolve::resolve(&mut config, dir, &at, &mut lookup, &mut problems);
        if !problems.is_empty() {
            return Err(problems);
        }
        secrets.sort_by_key(|s| std::cmp::Reverse(s.len()));
        let value = config.remove(resolve::KEY).unwrap_or_default();
        let opened = serde_json::from_value::<Connection>(value)
            .map_err(|e| Diagnostic::error(format!("connection \"{name}\" can't be used: {e}")))
            .and_then(|c| Database::open(&c));
        match opened {
            Ok(database) => Ok(OpenedConnection { database, secrets }),
            Err(d) => Err(Diagnostics::from(mask(&secrets, d))),
        }
    }
}
