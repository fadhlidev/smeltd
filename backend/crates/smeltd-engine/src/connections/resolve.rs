//! Puts connection files into step configs while a run fills in `${...}`
//! references: a top-level `connection: <name>` becomes the whole
//! connection, its own references filled in from the same values.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use serde_json::Value;
use smeltd_core::{Diagnostic, Diagnostics, KeyPath};
use smeltd_spec::connection::{DIR, is_connection_name, parse_connection_file};
use smeltd_spec::vars::{self, Ref};

/// The config key naming a connection.
pub(crate) const KEY: &str = "connection";

/// Where a step's config sits, for messages.
pub(crate) struct At<'a> {
    /// Step id.
    pub id: &'a str,
    /// `Node` or `Task`.
    pub what: &'a str,
    /// Key path of the step's `connection` key in the definition.
    pub path: KeyPath,
}

/// Replaces `config.connection`, when it names a connection, with the
/// connection read from `<project>/connections/<name>.yaml`, references
/// filled in by `lookup`. A SQLite `database` given as a relative file
/// name is made absolute from the project folder.
///
/// Problems (no project folder, missing or bad file, references without a
/// value) are added to `problems` at the `connection` key.
pub(crate) fn resolve(
    config: &mut BTreeMap<String, Value>,
    project: Option<&Path>,
    at: &At<'_>,
    lookup: &mut dyn FnMut(Ref<'_>) -> Option<Value>,
    problems: &mut Diagnostics,
) {
    let Some(Value::String(name)) = config.get(KEY) else {
        return;
    };
    match read(name, project, at, lookup) {
        Ok(v) => {
            config.insert(KEY.to_owned(), v);
        }
        Err(ds) => problems.extend(ds),
    }
}

/// The connection named `name`, read and filled in.
///
/// # Errors
/// Every problem found, at the step's `connection` key.
fn read(
    name: &str,
    project: Option<&Path>,
    at: &At<'_>,
    lookup: &mut dyn FnMut(Ref<'_>) -> Option<Value>,
) -> Result<Value, Diagnostics> {
    let fail = |summary: String, detail: String| {
        Diagnostics::from(
            Diagnostic::error(format!("{} \"{}\": {summary}", at.what, at.id))
                .with_detail(detail)
                .at_step(at.id)
                .at_path(at.path.clone()),
        )
    };
    if !is_connection_name(name) {
        return Err(fail(
            format!("\"{name}\" can't name a connection. Use letters, digits, \"_\" and \"-\"."),
            format!("connection `{name}`: name must match [A-Za-z0-9_][A-Za-z0-9_-]*"),
        ));
    }
    let Some(project) = project else {
        return Err(fail(
            format!(
                "connection \"{name}\" can't be found: this run has no project folder to read {DIR}/{name}.yaml from."
            ),
            "connection without a project folder".to_owned(),
        ));
    };
    let path = file(project, name);
    let src = std::fs::read_to_string(&path).map_err(|e| {
        let summary = if e.kind() == std::io::ErrorKind::NotFound {
            format!("connection \"{name}\" doesn't exist. Add the file {DIR}/{name}.yaml to the project.")
        } else {
            format!("connection \"{name}\" can't be read from {}.", path.display())
        };
        fail(summary, e.to_string())
    })?;
    let map = parse_connection_file(&src).map_err(|ds| {
        let mut out = Diagnostics::new();
        for d in ds.iter() {
            let line = d
                .location
                .line
                .map(|l| format!(" (line {l})"))
                .unwrap_or_default();
            out.extend(fail(
                format!("{DIR}/{name}.yaml{line}: {}", d.summary),
                d.detail.clone().unwrap_or_default(),
            ));
        }
        out
    })?;
    fill(name, map, project, at, lookup)
}

/// The connection `name` written as `map` (a file's keys, or a draft not
/// saved yet): references filled in by `lookup`, its name set, a relative
/// SQLite file made absolute from `project`.
///
/// # Errors
/// A reference without a value, at the step's `connection` key.
pub(crate) fn fill(
    name: &str,
    map: BTreeMap<String, Value>,
    project: &Path,
    at: &At<'_>,
    lookup: &mut dyn FnMut(Ref<'_>) -> Option<Value>,
) -> Result<Value, Diagnostics> {
    let fail = |summary: String, detail: String| {
        Diagnostics::from(
            Diagnostic::error(format!("{} \"{}\": {summary}", at.what, at.id))
                .with_detail(detail)
                .at_step(at.id)
                .at_path(at.path.clone()),
        )
    };
    let e = vars::expand(&Value::Object(map.into_iter().collect()), lookup);
    if !e.missing.is_empty() {
        let mut out = Diagnostics::new();
        for (key, written) in e.missing {
            out.extend(fail(
                format!(
                    "\"${{{written}}}\" in {DIR}/{name}.yaml (at \"{key}\") has no value. {}",
                    fix(&written)
                ),
                format!("unresolved reference `${{{written}}}`"),
            ));
        }
        return Err(out);
    }
    let mut value = e.value;
    if let Value::Object(m) = &mut value {
        m.insert("name".to_owned(), Value::String(name.to_owned()));
        sqlite_path(m, project);
    }
    Ok(value)
}

/// Where connection `name` of `project` is kept.
pub fn file(project: &Path, name: &str) -> PathBuf {
    project.join(DIR).join(format!("{name}.yaml"))
}

/// Makes the `database` of a SQLite connection absolute from `project`,
/// so it means the same file whichever folder the run starts in.
/// `:memory:` and absolute names are kept.
fn sqlite_path(m: &mut serde_json::Map<String, Value>, project: &Path) {
    if m.get("type").and_then(Value::as_str) != Some("sqlite") {
        return;
    }
    if let Some(Value::String(db)) = m.get_mut("database")
        && db != ":memory:"
        && !db.trim().is_empty()
        && Path::new(db.as_str()).is_relative()
    {
        *db = project.join(db.as_str()).to_string_lossy().into_owned();
    }
}

/// How to give a value to the reference written as `written`.
fn fix(written: &str) -> String {
    match written.strip_prefix("secret:") {
        Some(name) => format!("Store the secret \"{name}\" first."),
        None => "Give it for the run or set it in the environment.".to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    /// A project folder holding `files` (name, text) under `connections/`.
    fn project(files: &[(&str, &str)]) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("smeltd-conn-{}", uuid::Uuid::now_v7()));
        std::fs::create_dir_all(dir.join(DIR)).expect("mkdir");
        for (name, text) in files {
            std::fs::write(file(&dir, name), text).expect("write");
        }
        dir
    }

    /// Where problems point.
    fn at() -> At<'static> {
        At {
            id: "n",
            what: "Node",
            path: KeyPath::root().key("nodes").index(0).key(KEY),
        }
    }

    /// Looks up `S` as a secret and `V` as a variable.
    fn lookup(r: Ref<'_>) -> Option<Value> {
        match r {
            Ref::Secret("S") => Some(json!("pw-91")),
            Ref::Var("V") => Some(json!("db.example")),
            _ => None,
        }
    }

    /// Runs [`resolve`] on `config` in `dir`.
    fn run(config: Value, dir: Option<&Path>) -> (BTreeMap<String, Value>, Diagnostics) {
        let mut c: BTreeMap<String, Value> = serde_json::from_value(config).expect("map");
        let mut ds = Diagnostics::new();
        resolve(&mut c, dir, &at(), &mut lookup, &mut ds);
        (c, ds)
    }

    /// A named connection is read, its references filled in, its name kept.
    #[test]
    fn reads_the_file() {
        let dir = project(&[(
            "shop",
            "type: postgres\nhost: ${V}\ndatabase: shop\npassword: ${secret:S}\n",
        )]);
        let (c, ds) = run(json!({ "connection": "shop", "sql": "x" }), Some(&dir));
        assert!(ds.is_empty(), "{ds:?}");
        assert_eq!(
            c[KEY],
            json!({ "type": "postgres", "host": "db.example", "database": "shop", "password": "pw-91", "name": "shop" })
        );
        assert_eq!(c["sql"], json!("x"));
    }

    /// Configs without a connection name are left alone.
    #[test]
    fn leaves_other_configs() {
        let (c, ds) = run(json!({ "sql": "x" }), None);
        assert!(ds.is_empty());
        assert_eq!(c.len(), 1);
        let (c, ds) = run(json!({ "connection": { "type": "sqlite" } }), None);
        assert!(ds.is_empty());
        assert_eq!(c[KEY], json!({ "type": "sqlite" }));
    }

    /// Relative SQLite files start at the project; others are kept.
    #[test]
    fn anchors_sqlite_files() {
        let dir = project(&[
            ("a", "type: sqlite\ndatabase: data/a.db\n"),
            ("m", "type: sqlite\ndatabase: \":memory:\"\n"),
            ("p", "type: postgres\ndatabase: data/a.db\n"),
        ]);
        let (c, _) = run(json!({ "connection": "a" }), Some(&dir));
        let want = dir.join("data/a.db").to_string_lossy().into_owned();
        assert_eq!(c[KEY]["database"], json!(want));
        let (c, _) = run(json!({ "connection": "m" }), Some(&dir));
        assert_eq!(c[KEY]["database"], json!(":memory:"));
        let (c, _) = run(json!({ "connection": "p" }), Some(&dir));
        assert_eq!(c[KEY]["database"], json!("data/a.db"));
    }

    /// The first summary of `ds`, checking it points at the key.
    fn summary(ds: &Diagnostics) -> String {
        let d = ds.first_error().expect("error");
        assert_eq!(
            d.location.path.as_ref().expect("path").to_string(),
            "nodes[0].connection"
        );
        d.summary.clone()
    }

    /// Missing files, bad names, no project, bad YAML and unknown
    /// references are reported at the key.
    #[test]
    fn reports_problems() {
        let dir = project(&[
            ("bad", "type: [1\n"),
            (
                "refs",
                "type: postgres\ndatabase: d\npassword: ${secret:NOPE}\nuser: ${NOPE}\n",
            ),
        ]);
        let (_, ds) = run(json!({ "connection": "gone" }), Some(&dir));
        assert!(summary(&ds).contains("doesn't exist. Add the file connections/gone.yaml"));
        let (_, ds) = run(json!({ "connection": "../x" }), Some(&dir));
        assert!(summary(&ds).contains("can't name a connection"));
        let (_, ds) = run(json!({ "connection": "shop" }), None);
        assert!(summary(&ds).contains("no project folder"));
        let (_, ds) = run(json!({ "connection": "bad" }), Some(&dir));
        assert!(
            summary(&ds).contains("connections/bad.yaml (line 1)"),
            "{ds:?}"
        );
        let (_, ds) = run(json!({ "connection": "refs" }), Some(&dir));
        assert_eq!(ds.len(), 2);
        let all: Vec<_> = ds.iter().map(|d| d.summary.clone()).collect();
        assert!(
            all.iter().any(|s| s.contains("Store the secret \"NOPE\"")),
            "{all:?}"
        );
        assert!(
            all.iter().any(|s| s.contains("set it in the environment")),
            "{all:?}"
        );
    }

    /// A folder where the file should be can't be read.
    #[test]
    fn reports_unreadable_files() {
        let dir = project(&[]);
        std::fs::create_dir_all(file(&dir, "d")).expect("mkdir");
        let (_, ds) = run(json!({ "connection": "d" }), Some(&dir));
        assert!(summary(&ds).contains("can't be read from"));
    }

    /// A run puts the connection into node and task configs, with the
    /// run's values filled in.
    #[test]
    fn runs_put_connections_in() {
        let dir = project(&[("shop", "type: sqlite\ndatabase: ${DB}\n")]);
        let ctx = crate::vars::RunContext::new()
            .with_project_dir(&dir)
            .with_params([("DB".to_owned(), json!("a.db"))]);
        let d = smeltd_spec::Definition::parse(
            "apiVersion: smeltd/v1\nkind: Pipeline\nname: p\nnodes:\n  - { id: n, type: t, connection: shop }\n",
        )
        .expect("parse");
        let smeltd_spec::Definition::Pipeline(p) = crate::vars::prepare(&d, &ctx).expect("ok").def
        else {
            panic!("pipeline");
        };
        let want = dir.join("a.db").to_string_lossy().into_owned();
        assert_eq!(
            p.nodes[0].config[KEY],
            json!({ "type": "sqlite", "database": want, "name": "shop" })
        );
        let d = smeltd_spec::Definition::parse(
            "apiVersion: smeltd/v1\nkind: Workflow\nname: w\ntasks:\n  - { id: t, type: x, connection: gone }\n",
        )
        .expect("parse");
        let ds = crate::vars::prepare(&d, &ctx).expect_err("missing");
        let e = ds.first_error().expect("error");
        assert!(
            e.summary.starts_with("Task \"t\": connection \"gone\""),
            "{}",
            e.summary
        );
        assert_eq!(
            e.location.path.as_ref().expect("path").to_string(),
            "tasks[0].connection"
        );
    }
}
