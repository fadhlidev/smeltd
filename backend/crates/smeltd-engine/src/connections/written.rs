//! Checks of a connection as written, before its `${...}` references are
//! filled in: what saving one from the API needs. Keys must be known, the
//! `type` a database smeltd reads, the password a secret reference, and
//! when nothing is left to fill in, the keys must pass the checks a run
//! makes too.

use std::collections::BTreeMap;
use std::sync::LazyLock;

use serde_json::Value;
use smeltd_core::{Diagnostic, Diagnostics, KeyPath};
use smeltd_spec::suggest::hint;
use smeltd_spec::vars::{self, Piece, Ref};

use super::config::{Connection, Driver};

/// Values `type` takes, in the order messages list them.
pub const TYPES: [&str; 8] = [
    "postgres",
    "mysql",
    "mariadb",
    "sqlite",
    "sqlserver",
    "clickhouse",
    "snowflake",
    "bigquery",
];

/// Keys a connection file may hold, from the schema of [`Connection`]
/// (`name` is left out: it comes from the file name).
static KEYS: LazyLock<Vec<String>> = LazyLock::new(|| {
    let schema = schemars::schema_for!(Connection);
    schema
        .get("properties")
        .and_then(Value::as_object)
        .map(|p| p.keys().filter(|k| *k != "name").cloned().collect())
        .unwrap_or_default()
});

/// Keys a connection file may hold.
pub fn keys() -> &'static [String] {
    &KEYS
}

/// Every problem of the connection written as `map`, each at its key.
/// Empty when it can be saved.
pub fn check_written(map: &BTreeMap<String, Value>) -> Diagnostics {
    let mut out = Diagnostics::new();
    for k in map.keys().filter(|k| !KEYS.contains(k)) {
        let also = hint(k, KEYS.iter().map(String::as_str));
        push(
            &mut out,
            k,
            format!("\"{k}\" isn't a connection key.{also}"),
        );
    }
    check_type(map.get("type"), &mut out);
    if let Some(p) = map.get("password")
        && !secret_only(p)
    {
        push(
            &mut out,
            "password",
            "\"password\" must be a secret reference like \"${secret:NAME}\": store the password as a secret, never in the file.".to_owned(),
        );
    }
    for (k, v) in map {
        bad_templates(k, v, &mut out);
    }
    if out.is_empty() && !map.values().any(has_refs) {
        let value = Value::Object(map.clone().into_iter().collect());
        match serde_json::from_value::<Connection>(value) {
            Ok(c) => {
                for p in c.problems() {
                    push(&mut out, p.key, p.message);
                }
            }
            Err(e) => out.push(Diagnostic::error(format!(
                "The connection can't be used: {e}."
            ))),
        }
    }
    out
}

/// Adds the error `summary` at `key` (`pool.max` is two levels deep).
fn push(out: &mut Diagnostics, key: &str, summary: String) {
    let path = key.split('.').fold(KeyPath::root(), KeyPath::key);
    out.push(Diagnostic::error(summary).at_path(path));
}

/// Checks `type` is there and, unless it is a reference, names a
/// database smeltd reads.
fn check_type(t: Option<&Value>, out: &mut Diagnostics) {
    let list = TYPES.join(", ");
    match t {
        None => push(
            out,
            "type",
            format!("A connection needs \"type\": one of {list}."),
        ),
        Some(v) if has_refs(v) => {}
        Some(v) if serde_json::from_value::<Driver>(v.clone()).is_ok() => {}
        Some(v) => {
            let written = v.as_str().map_or_else(|| v.to_string(), str::to_owned);
            let also = hint(&written, TYPES);
            push(
                out,
                "type",
                format!("\"{written}\" isn't a database type. Use one of {list}.{also}"),
            );
        }
    }
}

/// True for no password (null or empty) or exactly one `${secret:NAME}`.
fn secret_only(v: &Value) -> bool {
    match v {
        Value::Null => true,
        Value::String(s) if s.is_empty() => true,
        Value::String(s) => {
            matches!(vars::parse(s).as_deref(), Ok([Piece::Ref(Ref::Secret(_))]))
        }
        _ => false,
    }
}

/// True when a string in `v` holds a `${...}` reference (or a broken one),
/// so its final value is only known when a run fills it in.
fn has_refs(v: &Value) -> bool {
    match v {
        Value::String(s) => {
            vars::parse(s).map_or(true, |ps| ps.iter().any(|p| matches!(p, Piece::Ref(_))))
        }
        Value::Array(a) => a.iter().any(has_refs),
        Value::Object(m) => m.values().any(has_refs),
        _ => false,
    }
}

/// Adds an error for each string under `key` whose `${...}` can't be read.
fn bad_templates(key: &str, v: &Value, out: &mut Diagnostics) {
    match v {
        Value::String(s) => {
            if let Err(e) = vars::parse(s) {
                let why = match e {
                    vars::TemplateError::Unclosed => "a \"${\" isn't closed with \"}\"".to_owned(),
                    vars::TemplateError::BadName(n) => format!("\"${{{n}}}\" isn't a valid name"),
                };
                push(out, key, format!("\"{key}\" can't be read: {why}."));
            }
        }
        Value::Object(m) => {
            for (k, v) in m {
                bad_templates(&format!("{key}.{k}"), v, out);
            }
        }
        Value::Array(a) => a.iter().for_each(|v| bad_templates(key, v, out)),
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    /// `map` as a `BTreeMap`.
    fn keys_of(map: Value) -> BTreeMap<String, Value> {
        serde_json::from_value(map).expect("map")
    }

    /// Summaries and paths of the problems of `map`.
    fn problems(map: Value) -> Vec<(String, String)> {
        check_written(&keys_of(map))
            .iter()
            .map(|d| {
                let path = serde_json::to_value(&d.location.path).expect("path");
                (d.summary.clone(), path.to_string())
            })
            .collect()
    }

    /// Connection keys come from the schema; `name` isn't one.
    #[test]
    fn knows_the_keys() {
        for k in [
            "type", "host", "port", "database", "user", "password", "sslmode", "options", "pool",
        ] {
            assert!(keys().iter().any(|x| x == k), "{k}");
        }
        assert!(!keys().iter().any(|x| x == "name"));
    }

    /// Every listed type is a database smeltd reads.
    #[test]
    fn lists_real_types() {
        for t in TYPES {
            let d: Driver = serde_json::from_value(json!(t)).expect(t);
            assert_eq!(d.name(), t);
        }
    }

    /// Complete connections, and ones with references left, pass.
    #[test]
    fn accepts_good_connections() {
        assert!(problems(json!({ "type": "sqlite", "database": "a.db" })).is_empty());
        let pg = json!({
            "type": "postgres", "host": "${DB_HOST}", "port": "${DB_PORT}",
            "database": "shop", "user": "etl", "password": "${secret:SHOP}",
            "pool": { "max": 4 }
        });
        assert!(problems(pg).is_empty());
        assert!(problems(json!({ "type": "${KIND}", "database": "x", "password": "" })).is_empty());
        assert!(
            problems(json!({ "type": "sqlite", "database": "x", "password": null })).is_empty()
        );
    }

    /// Unknown keys get a hint; a missing or unknown type is named.
    #[test]
    fn reports_keys_and_types() {
        let p = problems(json!({ "type": "postgress", "databse": "x" }));
        assert_eq!(p.len(), 2, "{p:?}");
        assert!(
            p[0].0.contains("\"databse\" isn't") && p[0].0.contains("\"database\"?"),
            "{p:?}"
        );
        assert_eq!(p[0].1, "\"databse\"");
        assert!(p[1].0.contains("Did you mean \"postgres\"?"), "{p:?}");
        let p = problems(json!({ "database": "x" }));
        assert!(p[0].0.starts_with("A connection needs \"type\""), "{p:?}");
        let p = problems(json!({ "type": 5, "database": "x" }));
        assert!(p[0].0.starts_with("\"5\" isn't a database type"), "{p:?}");
    }

    /// Passwords only as secret references.
    #[test]
    fn refuses_plain_passwords() {
        for pw in [
            json!("hunter2"),
            json!("${PW}"),
            json!("x${secret:A}"),
            json!(5),
        ] {
            let p = problems(json!({ "type": "sqlite", "database": "x", "password": pw }));
            assert!(p[0].0.contains("must be a secret reference"), "{pw}: {p:?}");
            assert_eq!(p[0].1, "\"password\"");
        }
    }

    /// Broken references are reported at their key, nested ones too.
    #[test]
    fn reports_bad_references() {
        let p =
            problems(json!({ "type": "sqlite", "database": "${x", "options": { "a": "${b c}" } }));
        assert_eq!(p.len(), 2, "{p:?}");
        assert!(p[0].0.contains("isn't closed"), "{p:?}");
        assert!(p[1].0.contains("\"${b c}\" isn't a valid name"), "{p:?}");
        assert_eq!(p[1].1, "\"options.a\"");
        let p = problems(json!({ "type": "sqlite", "database": "x", "options": { "l": ["${"] } }));
        assert!(p[0].0.contains("isn't closed"), "{p:?}");
    }

    /// Without references left, the run's checks apply too.
    #[test]
    fn runs_the_full_checks() {
        let p = problems(json!({ "type": "postgres", "database": "d", "pool": { "max": 0 } }));
        let keys: Vec<_> = p.iter().map(|(_, k)| k.as_str()).collect();
        assert_eq!(keys, ["\"host\"", "\"user\"", "\"pool.max\""], "{p:?}");
        let p = problems(json!({ "type": "sqlite", "database": "d", "port": "x" }));
        assert!(p[0].0.starts_with("The connection can't be used"), "{p:?}");
    }
}
