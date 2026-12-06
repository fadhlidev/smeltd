//! Puts connection files into step configs while a run fills in `${...}`
//! references: a top-level `connection: <name>` becomes the whole
//! connection, its own references filled in from the same values. Storage
//! files (`storage: <name>`) are put in the same way, through [`Kind`].

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use serde_json::Value;
use smeltd_core::{Diagnostic, Diagnostics, KeyPath};
use smeltd_spec::connection::{DIR, is_connection_name, parse_connection_file};
use smeltd_spec::vars::{self, Ref};

/// The config key naming a connection.
pub(crate) const KEY: &str = "connection";

/// A kind of project file a step names by a top-level config key.
pub(crate) struct Kind {
    /// Config key holding the name, also the word used in messages.
    pub key: &'static str,
    /// Project folder holding the files.
    pub dir: &'static str,
    /// Whether a name may name a file (no path tricks).
    pub is_name: fn(&str) -> bool,
    /// Reads a file as a mapping.
    pub parse: fn(&str) -> Result<BTreeMap<String, Value>, Diagnostics>,
    /// Last touches once references are filled in (project-relative
    /// files made absolute).
    pub finish: fn(&mut serde_json::Map<String, Value>, &Path),
}

/// Connection files: `connection: <name>` from `connections/`.
pub(crate) const CONNECTION: Kind = Kind {
    key: KEY,
    dir: DIR,
    is_name: is_connection_name,
    parse: parse_connection_file,
    finish: sqlite_path,
};

/// Reference connection files (`table_compare`): `reference_connection: <name>` from `connections/`.
pub(crate) const REFERENCE_CONNECTION: Kind = Kind {
    key: "reference_connection",
    dir: DIR,
    is_name: is_connection_name,
    parse: parse_connection_file,
    finish: sqlite_path,
};

/// Compare connection files (`table_compare`): `compare_connection: <name>` from `connections/`.
pub(crate) const COMPARE_CONNECTION: Kind = Kind {
    key: "compare_connection",
    dir: DIR,
    is_name: is_connection_name,
    parse: parse_connection_file,
    finish: sqlite_path,
};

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
    resolve_as(&CONNECTION, config, project, at, lookup, problems);
}

/// [`resolve`] for any `kind` of file: `config[kind.key]`, when it is a
/// name, becomes the file read from `<project>/<kind.dir>/<name>.yaml`.
pub(crate) fn resolve_as(
    kind: &Kind,
    config: &mut BTreeMap<String, Value>,
    project: Option<&Path>,
    at: &At<'_>,
    lookup: &mut dyn FnMut(Ref<'_>) -> Option<Value>,
    problems: &mut Diagnostics,
) {
    let Some(Value::String(name)) = config.get(kind.key) else {
        return;
    };
    match read(kind, name, project, at, lookup) {
        Ok(v) => {
            config.insert(kind.key.to_owned(), v);
        }
        Err(ds) => problems.extend(ds),
    }
}

/// A problem at the step's key: `summary` after the step, `detail` under it.
fn fail(at: &At<'_>, summary: String, detail: String) -> Diagnostics {
    Diagnostics::from(
        Diagnostic::error(format!("{} \"{}\": {summary}", at.what, at.id))
            .with_detail(detail)
            .at_step(at.id)
            .at_path(at.path.clone()),
    )
}

/// The `kind` file named `name`, read and filled in.
///
/// # Errors
/// Every problem found, at the step's key.
fn read(
    kind: &Kind,
    name: &str,
    project: Option<&Path>,
    at: &At<'_>,
    lookup: &mut dyn FnMut(Ref<'_>) -> Option<Value>,
) -> Result<Value, Diagnostics> {
    let (what, dir) = (kind.key, kind.dir);
    if !(kind.is_name)(name) {
        return Err(fail(
            at,
            format!("\"{name}\" can't name a {what}. Use letters, digits, \"_\" and \"-\"."),
            format!("{what} `{name}`: name must match [A-Za-z0-9_][A-Za-z0-9_-]*"),
        ));
    }
    let Some(project) = project else {
        return Err(fail(
            at,
            format!(
                "{what} \"{name}\" can't be found: this run has no project folder to read {dir}/{name}.yaml from."
            ),
            format!("{what} without a project folder"),
        ));
    };
    let path = project.join(dir).join(format!("{name}.yaml"));
    let src = std::fs::read_to_string(&path).map_err(|e| {
        let summary = if e.kind() == std::io::ErrorKind::NotFound {
            format!(
                "{what} \"{name}\" doesn't exist. Add the file {dir}/{name}.yaml to the project."
            )
        } else {
            format!("{what} \"{name}\" can't be read from {}.", path.display())
        };
        fail(at, summary, e.to_string())
    })?;
    let map = (kind.parse)(&src).map_err(|ds| {
        let mut out = Diagnostics::new();
        for d in ds.iter() {
            let line = d
                .location
                .line
                .map(|l| format!(" (line {l})"))
                .unwrap_or_default();
            out.extend(fail(
                at,
                format!("{dir}/{name}.yaml{line}: {}", d.summary),
                d.detail.clone().unwrap_or_default(),
            ));
        }
        out
    })?;
    fill_as(kind, name, map, project, at, lookup)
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
    fill_as(&CONNECTION, name, map, project, at, lookup)
}

/// [`fill`] for any `kind` of file.
///
/// # Errors
/// A reference without a value, at the step's key.
fn fill_as(
    kind: &Kind,
    name: &str,
    map: BTreeMap<String, Value>,
    project: &Path,
    at: &At<'_>,
    lookup: &mut dyn FnMut(Ref<'_>) -> Option<Value>,
) -> Result<Value, Diagnostics> {
    let e = vars::expand(&Value::Object(map.into_iter().collect()), lookup);
    if !e.missing.is_empty() {
        let mut out = Diagnostics::new();
        for (key, written) in e.missing {
            out.extend(fail(
                at,
                format!(
                    "\"${{{written}}}\" in {}/{name}.yaml (at \"{key}\") has no value. {}",
                    kind.dir,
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
        (kind.finish)(m, project);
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

    /// Secondary connection keys (`reference_connection`, `compare_connection`)
    /// resolve from `connections/<name>.yaml` the same way as `connection`.
    #[test]
    fn runs_put_reference_and_compare_connections_in() {
        let dir = project(&[
            ("refdb", "type: sqlite\ndatabase: ref.db\n"),
            ("cmpdb", "type: sqlite\ndatabase: cmp.db\n"),
        ]);
        let ctx = crate::vars::RunContext::new().with_project_dir(&dir);
        let d = smeltd_spec::Definition::parse(
            "apiVersion: smeltd/v1\nkind: Pipeline\nname: p\nnodes:\n  - { id: c, type: table_compare, reference_connection: refdb, compare_connection: cmpdb }\n",
        )
        .expect("parse");
        let smeltd_spec::Definition::Pipeline(p) = crate::vars::prepare(&d, &ctx).expect("ok").def
        else {
            panic!("pipeline");
        };
        assert_eq!(
            p.nodes[0].config["reference_connection"]["name"],
            json!("refdb")
        );
        assert_eq!(
            p.nodes[0].config["compare_connection"]["name"],
            json!("cmpdb")
        );
    }
}
