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
        self.open_with(name, |at, lookup, project| {
            let mut config =
                BTreeMap::from([(resolve::KEY.to_owned(), Value::String(name.into()))]);
            let mut problems = Diagnostics::new();
            resolve::resolve(&mut config, project, at, lookup, &mut problems);
            if !problems.is_empty() {
                return Err(problems);
            }
            Ok(config.remove(resolve::KEY).unwrap_or_default())
        })
    }

    /// Like [`Self::open_connection`] for a connection written as `keys`
    /// but not saved yet (a Studio draft), named `name` in messages.
    ///
    /// # Errors
    /// No project folder, a reference without a value, or keys that don't
    /// fit the database type; secret values are hidden.
    pub fn open_draft_connection(
        &self,
        name: &str,
        keys: BTreeMap<String, Value>,
    ) -> Result<OpenedConnection, Diagnostics> {
        self.open_with(name, |at, lookup, project| {
            let Some(project) = project else {
                return Err(Diagnostics::from(Diagnostic::error(format!(
                    "connection \"{name}\" can't be used: there is no project folder."
                ))));
            };
            resolve::fill(name, keys, project, at, lookup)
        })
    }

    /// Opens the connection `name` whose filled-in keys `read` returns,
    /// given where problems point, the reference lookup of this context
    /// and the project folder. Secret values `read` used are kept so
    /// messages can hide them.
    fn open_with(
        &self,
        name: &str,
        read: impl FnOnce(
            &At<'_>,
            &mut dyn FnMut(Ref<'_>) -> Option<Value>,
            Option<&std::path::Path>,
        ) -> Result<Value, Diagnostics>,
    ) -> Result<OpenedConnection, Diagnostics> {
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
        let at = At {
            id: name,
            what: "Connection",
            path: KeyPath::root(),
        };
        let value = read(&at, &mut lookup, self.project_dir.as_deref())?;
        secrets.sort_by_key(|s| std::cmp::Reverse(s.len()));
        let opened = serde_json::from_value::<Connection>(value)
            .map_err(|e| Diagnostic::error(format!("connection \"{name}\" can't be used: {e}")))
            .and_then(|c| Database::open(&c));
        match opened {
            Ok(database) => Ok(OpenedConnection { database, secrets }),
            Err(d) => Err(Diagnostics::from(mask(&secrets, d))),
        }
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    /// A fresh project folder.
    fn project() -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!("smeltd-open-{}", uuid::Uuid::now_v7()));
        std::fs::create_dir_all(&dir).expect("mkdir");
        dir
    }

    /// A draft is filled in from the context and a relative SQLite file
    /// starts at the project.
    #[tokio::test]
    async fn opens_drafts() {
        let dir = project();
        let ctx = RunContext::new()
            .with_project_dir(&dir)
            .with_params([("F".to_owned(), json!("a.db"))]);
        let keys = BTreeMap::from([
            ("type".to_owned(), json!("sqlite")),
            ("database".to_owned(), json!("${F}")),
        ]);
        let o = ctx.open_draft_connection("shop", keys).expect("open");
        assert_eq!(o.database.label, "connection \"shop\"");
        assert_eq!(o.database.address, dir.join("a.db").to_string_lossy());
    }

    /// Drafts need a project, references with values and fitting keys.
    #[test]
    fn reports_draft_problems() {
        let keys = || {
            BTreeMap::from([
                ("type".to_owned(), json!("postgres")),
                ("database".to_owned(), json!("${NOPE}")),
            ])
        };
        let ds = RunContext::new()
            .open_draft_connection("x", keys())
            .expect_err("no project");
        assert!(
            ds.first_error()
                .expect("e")
                .summary
                .contains("no project folder")
        );
        let ctx = RunContext::new().with_project_dir(project());
        let ds = ctx.open_draft_connection("x", keys()).expect_err("missing");
        assert!(ds.first_error().expect("e").summary.contains("${NOPE}"));
        let pg = BTreeMap::from([
            ("type".to_owned(), json!("postgres")),
            ("database".to_owned(), json!("d")),
        ]);
        let ds = ctx.open_draft_connection("x", pg).expect_err("no host");
        assert!(ds.first_error().expect("e").summary.contains("\"host\""));
        let bad = BTreeMap::from([("type".to_owned(), json!("nosql"))]);
        let ds = ctx.open_draft_connection("x", bad).expect_err("type");
        assert!(
            ds.first_error()
                .expect("e")
                .summary
                .contains("can't be used")
        );
    }

    /// Secret values used by a draft are hidden from its messages.
    #[tokio::test]
    async fn hides_draft_secrets() {
        let ctx = RunContext::new().with_project_dir(project()).with_secrets(
            crate::secrets::Secrets::new(
                [("SMELTD_SECRET_PW".to_owned(), "pw-77".to_owned())],
                None,
            ),
        );
        let keys = BTreeMap::from([
            ("type".to_owned(), json!("sqlite")),
            ("database".to_owned(), json!(":memory:")),
            ("password".to_owned(), json!("${secret:PW}")),
        ]);
        let o = ctx.open_draft_connection("s", keys).expect("open");
        let d = o.hide(Diagnostic::error("bad pw-77").with_detail("pw-77!"));
        assert_eq!(d.summary, "bad ***");
        assert_eq!(d.detail.as_deref(), Some("***!"));
    }
}
