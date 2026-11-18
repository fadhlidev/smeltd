//! Format versions: which `apiVersion` this build writes, and the chain of
//! migrations that reads older files.
//!
//! A file is upgraded in memory when it is loaded: each [`Migration`] turns
//! the raw document of one version into the next, until it reaches
//! [`API_VERSION`]. The file on disk is never touched; the loader adds a
//! warning so the author knows to update it. A version with no path to the
//! current one is left as is and rejected by validation.
//!
//! To change the format: bump [`API_VERSION`], add a migration from the old
//! value to [`MIGRATIONS`], and test it with a file in the old shape.

use std::collections::BTreeMap;

use serde_value::Value;
use smeltd_core::{Diagnostic, KeyPath};

/// The `apiVersion` this build reads natively and writes.
pub const API_VERSION: &str = "smeltd/v1";

/// One step between two format versions.
#[derive(Debug, Clone, Copy)]
pub struct Migration {
    /// `apiVersion` it reads.
    pub from: &'static str,
    /// `apiVersion` it produces.
    pub to: &'static str,
    /// Rewrites the top-level mapping of a `from` document into a `to` one.
    /// `apiVersion` itself is updated by the caller.
    ///
    /// # Errors
    /// A plain sentence explaining what can't be carried over.
    pub apply: fn(&mut BTreeMap<Value, Value>) -> Result<(), String>,
}

/// Every known migration. Empty while `smeltd/v1` is the only format.
pub const MIGRATIONS: &[Migration] = &[];

/// Upgrades `doc` to [`API_VERSION`] with [`MIGRATIONS`]. See [`upgrade_with`].
///
/// # Errors
/// See [`upgrade_with`].
pub fn upgrade(doc: &mut BTreeMap<Value, Value>) -> Result<Option<Diagnostic>, Diagnostic> {
    upgrade_with(doc, MIGRATIONS, API_VERSION)
}

/// Upgrades `doc` to `current` by following `migrations` from its
/// `apiVersion`.
///
/// Returns a warning naming the old version when the document was upgraded,
/// `None` when it was already current or has no known path (missing,
/// non-text or unknown versions are left for validation to report).
///
/// # Errors
/// A migration failed; the document is then partly rewritten and must not
/// be used.
pub fn upgrade_with(
    doc: &mut BTreeMap<Value, Value>,
    migrations: &[Migration],
    current: &str,
) -> Result<Option<Diagnostic>, Diagnostic> {
    let key = Value::String("apiVersion".into());
    let Some(Value::String(found)) = doc.get(&key).cloned() else {
        return Ok(None);
    };
    let Some(path) = path(&found, migrations, current) else {
        return Ok(None);
    };
    if path.is_empty() {
        return Ok(None);
    }
    for step in path {
        (step.apply)(doc).map_err(|e| failed(&found, step, &e))?;
        doc.insert(key.clone(), Value::String(step.to.into()));
    }
    Ok(Some(
        Diagnostic::warning(format!(
            "This file uses the older format \"{found}\". It was read as \"{current}\"; update the file to keep it that way."
        ))
        .with_detail(format!("apiVersion `{found}` upgraded to `{current}` on load"))
        .at_path(KeyPath::root().key("apiVersion")),
    ))
}

/// Migrations leading from `from` to `current`, in order. Empty when `from`
/// is already current, `None` when there is no path (or the chain loops).
fn path<'m>(from: &str, migrations: &'m [Migration], current: &str) -> Option<Vec<&'m Migration>> {
    let mut steps = Vec::new();
    let mut at = from;
    while at != current {
        // A chain longer than the list must revisit a version: a loop.
        if steps.len() >= migrations.len() {
            return None;
        }
        let step = migrations.iter().find(|m| m.from == at)?;
        steps.push(step);
        at = step.to;
    }
    Some(steps)
}

/// A migration that couldn't carry the file over.
fn failed(found: &str, step: &Migration, why: &str) -> Diagnostic {
    Diagnostic::error(format!(
        "This file uses the older format \"{found}\" and can't be upgraded: {why}"
    ))
    .with_detail(format!(
        "migration `{}` -> `{}` failed: {why}",
        step.from, step.to
    ))
    .at_path(KeyPath::root().key("apiVersion"))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `v0` named the steps `steps`; `v1` calls them `nodes`.
    fn rename_steps(doc: &mut BTreeMap<Value, Value>) -> Result<(), String> {
        let steps = doc
            .remove(&Value::String("steps".into()))
            .ok_or("it has no \"steps\".")?;
        doc.insert(Value::String("nodes".into()), steps);
        Ok(())
    }

    /// `v1` to `v2`: nothing changes but the version.
    fn same(_: &mut BTreeMap<Value, Value>) -> Result<(), String> {
        Ok(())
    }

    /// Test chain `t/v0` -> `t/v1` -> `t/v2`.
    const CHAIN: &[Migration] = &[
        Migration {
            from: "t/v1",
            to: "t/v2",
            apply: same,
        },
        Migration {
            from: "t/v0",
            to: "t/v1",
            apply: rename_steps,
        },
    ];

    /// A document with the given top-level string pairs.
    fn doc(pairs: &[(&str, &str)]) -> BTreeMap<Value, Value> {
        pairs
            .iter()
            .map(|(k, v)| (Value::String((*k).into()), Value::String((*v).into())))
            .collect()
    }

    /// Reads a top-level string.
    fn get<'a>(d: &'a BTreeMap<Value, Value>, key: &str) -> Option<&'a str> {
        match d.get(&Value::String(key.into())) {
            Some(Value::String(s)) => Some(s),
            _ => None,
        }
    }

    /// An old file walks the whole chain and gets a warning naming its version.
    #[test]
    fn upgrades_through_the_chain() {
        let mut d = doc(&[("apiVersion", "t/v0"), ("steps", "x")]);
        let warn = upgrade_with(&mut d, CHAIN, "t/v2")
            .expect("upgrade")
            .expect("warning");
        assert!(!warn.is_error());
        assert!(warn.summary.contains("\"t/v0\""), "{}", warn.summary);
        assert_eq!(
            warn.location.path.map(|p| p.to_string()).as_deref(),
            Some("apiVersion")
        );
        assert_eq!(get(&d, "apiVersion"), Some("t/v2"));
        assert_eq!(get(&d, "nodes"), Some("x"));
        assert_eq!(get(&d, "steps"), None);
    }

    /// Current, unknown, missing and non-text versions are left untouched.
    #[test]
    fn leaves_other_files_alone() {
        for version in ["t/v2", "t/v9"] {
            let mut d = doc(&[("apiVersion", version), ("steps", "x")]);
            let before = d.clone();
            assert!(upgrade_with(&mut d, CHAIN, "t/v2").expect("ok").is_none());
            assert_eq!(d, before);
        }
        let mut none = doc(&[("kind", "Pipeline")]);
        assert!(
            upgrade_with(&mut none, CHAIN, "t/v2")
                .expect("ok")
                .is_none()
        );
        let mut number = BTreeMap::from([(Value::String("apiVersion".into()), Value::U8(1))]);
        assert!(
            upgrade_with(&mut number, CHAIN, "t/v2")
                .expect("ok")
                .is_none()
        );
    }

    /// A failing migration is an error that says why.
    #[test]
    fn reports_failed_migrations() {
        let mut d = doc(&[("apiVersion", "t/v0")]);
        let e = upgrade_with(&mut d, CHAIN, "t/v2").expect_err("no steps");
        assert!(e.is_error());
        assert_eq!(
            e.summary,
            "This file uses the older format \"t/v0\" and can't be upgraded: it has no \"steps\"."
        );
        assert_eq!(
            e.detail.as_deref(),
            Some("migration `t/v0` -> `t/v1` failed: it has no \"steps\".")
        );
    }

    /// A chain that loops never reaches the current version and is ignored.
    #[test]
    fn ignores_loops() {
        let looped = &[
            Migration {
                from: "a",
                to: "b",
                apply: same,
            },
            Migration {
                from: "b",
                to: "a",
                apply: same,
            },
        ];
        let mut d = doc(&[("apiVersion", "a")]);
        assert!(upgrade_with(&mut d, looped, "c").expect("ok").is_none());
    }

    /// Today's format needs no migration, and the shipped chain is sound.
    #[test]
    fn current_format_is_native() {
        let mut d = doc(&[("apiVersion", API_VERSION)]);
        assert!(upgrade(&mut d).expect("ok").is_none());
        for m in MIGRATIONS {
            assert!(
                path(m.from, MIGRATIONS, API_VERSION).is_some(),
                "{} is stranded",
                m.from
            );
        }
    }
}
