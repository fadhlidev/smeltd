//! `${...}` references inside step configs.
//!
//! - `${NAME}`: a variable (run parameter, environment file, process
//!   environment or parameter default; resolved by the engine).
//! - `${run.id}`, `${today}`, ...: built-ins, see [`BUILTINS`].
//! - `${secret:NAME}`: a secret, never written in the file itself.
//! - `$${` is a literal `${`. A `$` not followed by `{` stays as written.
//!
//! A string that is exactly one reference takes the variable's value with its
//! type, so `limit: ${ROWS}` gets a number. References inside longer text are
//! written out as text. Values are not expanded again.
//!
//! Why not a crate: the mature substitution crates (`shellexpand`, `subst`)
//! also expand bare `$NAME` (which breaks SQL `$1` placeholders and regex
//! replacements), don't allow dotted names like `run.id`, and only produce
//! text, so typed whole-value references can't be built on them.

use std::collections::BTreeMap;

use serde_json::Value;
use smeltd_core::{Diagnostic, KeyPath};

use crate::model::Definition;

/// Built-in variable names. Run parameters can't use the undotted ones.
pub const BUILTINS: [&str; 7] = [
    "run.id",
    "run.name",
    "run.started",
    "today",
    "yesterday",
    "project.dir",
    "env.name",
];

/// One `${...}` reference.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Ref<'a> {
    /// `${NAME}` or a built-in like `${run.id}`.
    Var(&'a str),
    /// `${secret:NAME}`.
    Secret(&'a str),
}

impl Ref<'_> {
    /// The reference as written between the braces (`N`, `secret:KEY`).
    pub fn written(&self) -> String {
        match self {
            Self::Var(n) => (*n).to_owned(),
            Self::Secret(n) => format!("secret:{n}"),
        }
    }
}

/// One part of a parsed string.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Piece<'a> {
    /// Text kept as is.
    Text(&'a str),
    /// A reference to replace.
    Ref(Ref<'a>),
}

/// Why a string isn't a valid template.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TemplateError {
    /// `${` without a closing `}`.
    Unclosed,
    /// `${...}` whose content isn't a valid name (empty, spaces, `-`, ...).
    BadName(String),
}

/// Splits `s` into text and references.
///
/// # Errors
/// The first unclosed `${` or invalid name.
pub fn parse(s: &str) -> Result<Vec<Piece<'_>>, TemplateError> {
    let mut out = Vec::new();
    let mut rest = s;
    while let Some(i) = rest.find('$') {
        let after = &rest[i + 1..];
        if let Some(escaped) = after.strip_prefix("${") {
            // `$${` is an escaped `${`: keep text up to and including one `$`.
            push_text(&mut out, &rest[..=i]);
            push_text(&mut out, "{");
            rest = escaped;
        } else if let Some(body) = after.strip_prefix('{') {
            push_text(&mut out, &rest[..i]);
            let end = body.find('}').ok_or(TemplateError::Unclosed)?;
            out.push(Piece::Ref(reference(&body[..end])?));
            rest = &body[end + 1..];
        } else {
            push_text(&mut out, &rest[..=i]);
            rest = after;
        }
    }
    push_text(&mut out, rest);
    Ok(out)
}

/// Appends `t` unless it is empty.
fn push_text<'a>(out: &mut Vec<Piece<'a>>, t: &'a str) {
    if !t.is_empty() {
        out.push(Piece::Text(t));
    }
}

/// Reads the inside of `${...}`.
fn reference(inner: &str) -> Result<Ref<'_>, TemplateError> {
    if let Some(name) = inner.strip_prefix("secret:") {
        return if is_identifier(name) {
            Ok(Ref::Secret(name))
        } else {
            Err(TemplateError::BadName(inner.to_owned()))
        };
    }
    if !inner.is_empty() && inner.split('.').all(is_identifier) {
        Ok(Ref::Var(inner))
    } else {
        Err(TemplateError::BadName(inner.to_owned()))
    }
}

/// True for an ASCII letter or `_`, then letters, digits or `_`.
pub fn is_identifier(name: &str) -> bool {
    let mut chars = name.chars();
    chars
        .next()
        .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

/// Result of [`expand`]: the new value, plus every reference that had no value
/// (left as written) with its key path below the expanded value.
#[derive(Debug, Clone, PartialEq)]
pub struct Expanded {
    /// The value with every known reference replaced.
    pub value: Value,
    /// References `lookup` didn't know, with their key path.
    pub missing: Vec<(KeyPath, String)>,
}

/// Replaces references in every string inside `v`. `lookup` returns a
/// reference's value, or `None` when it has none. Strings that aren't valid
/// templates are left alone ([`check_templates`] reports them).
pub fn expand(v: &Value, lookup: &mut dyn FnMut(Ref<'_>) -> Option<Value>) -> Expanded {
    let mut missing = Vec::new();
    let value = expand_at(v, &KeyPath::root(), lookup, &mut missing);
    Expanded { value, missing }
}

/// Recursive body of [`expand`].
fn expand_at(
    v: &Value,
    at: &KeyPath,
    lookup: &mut dyn FnMut(Ref<'_>) -> Option<Value>,
    missing: &mut Vec<(KeyPath, String)>,
) -> Value {
    match v {
        Value::String(s) => expand_str(s, at, lookup, missing),
        Value::Array(items) => Value::Array(
            items
                .iter()
                .enumerate()
                .map(|(i, x)| expand_at(x, &at.clone().index(i), lookup, missing))
                .collect(),
        ),
        Value::Object(map) => Value::Object(
            map.iter()
                .map(|(k, x)| (k.clone(), expand_at(x, &at.clone().key(k), lookup, missing)))
                .collect(),
        ),
        other => other.clone(),
    }
}

/// Expands one string: a lone reference keeps its value's type, anything
/// else becomes text.
fn expand_str(
    s: &str,
    at: &KeyPath,
    lookup: &mut dyn FnMut(Ref<'_>) -> Option<Value>,
    missing: &mut Vec<(KeyPath, String)>,
) -> Value {
    if !s.contains('$') {
        return Value::String(s.to_owned());
    }
    let Ok(pieces) = parse(s) else {
        return Value::String(s.to_owned());
    };
    let mut resolve = |r: Ref<'_>| {
        let found = lookup(r);
        if found.is_none() {
            missing.push((at.clone(), r.written()));
        }
        found
    };
    if let [Piece::Ref(r)] = pieces.as_slice() {
        return resolve(*r).unwrap_or_else(|| Value::String(s.to_owned()));
    }
    let mut out = String::with_capacity(s.len());
    for p in pieces {
        match p {
            Piece::Text(t) => out.push_str(t),
            Piece::Ref(r) => match resolve(r) {
                Some(v) => push_value(&mut out, &v),
                None => {
                    out.push_str("${");
                    out.push_str(&r.written());
                    out.push('}');
                }
            },
        }
    }
    Value::String(out)
}

/// Writes a value inside text: strings as is, `null` as nothing, anything
/// else as JSON.
fn push_value(out: &mut String, v: &Value) {
    match v {
        Value::String(s) => out.push_str(s),
        Value::Null => {}
        other => out.push_str(&other.to_string()),
    }
}

/// True if any string inside `v` contains a reference.
pub fn has_refs(v: &Value) -> bool {
    match v {
        Value::String(s) => {
            s.contains("${")
                && parse(s).is_ok_and(|ps| ps.iter().any(|p| matches!(p, Piece::Ref(_))))
        }
        Value::Array(items) => items.iter().any(has_refs),
        Value::Object(map) => map.values().any(has_refs),
        _ => false,
    }
}

/// Every malformed `${...}` in step configs, each pointing at its key.
pub(crate) fn check_templates(def: &Definition) -> Vec<Diagnostic> {
    let mut out = Vec::new();
    let steps: Vec<(&str, &str, &BTreeMap<String, Value>)> = match def {
        Definition::Pipeline(p) => p
            .nodes
            .iter()
            .map(|n| ("nodes", n.id.as_str(), &n.config))
            .collect(),
        Definition::Workflow(w) => w
            .tasks
            .iter()
            .map(|t| ("tasks", t.id.as_str(), &t.config))
            .collect(),
    };
    for (i, (list, id, config)) in steps.into_iter().enumerate() {
        let base = KeyPath::root().key(list).index(i);
        for (key, v) in config {
            check_value(v, &base.clone().key(key), id, &mut out);
        }
    }
    out
}

/// Recursive body of [`check_templates`].
fn check_value(v: &Value, at: &KeyPath, step: &str, out: &mut Vec<Diagnostic>) {
    match v {
        Value::String(s) if s.contains("${") => {
            if let Err(e) = parse(s) {
                out.push(template_problem(&e, s, step).at_path(at.clone()));
            }
        }
        Value::Array(items) => {
            for (i, x) in items.iter().enumerate() {
                check_value(x, &at.clone().index(i), step, out);
            }
        }
        Value::Object(map) => {
            for (k, x) in map {
                check_value(x, &at.clone().key(k), step, out);
            }
        }
        _ => {}
    }
}

/// The user-facing problem for a malformed template in `step`.
fn template_problem(e: &TemplateError, s: &str, step: &str) -> Diagnostic {
    match e {
        TemplateError::Unclosed => Diagnostic::error(format!(
            "Step \"{step}\": \"${{\" is never closed. Add \"}}\", or write \"$${{\" for a literal \"${{\"."
        ))
        .with_detail(format!("unclosed `${{` in `{s}`")),
        TemplateError::BadName(name) => Diagnostic::error(format!(
            "Step \"{step}\": \"${{{name}}}\" is not a valid variable. Use letters, digits and \"_\" (dots for built-ins like run.id)."
        ))
        .with_detail(format!("bad variable name `{name}` in `{s}`")),
    }
    .at_step(step)
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    /// Variables used by the expansion tests.
    fn lookup(r: Ref<'_>) -> Option<Value> {
        match r {
            Ref::Var("N") => Some(json!(5)),
            Ref::Var("S") => Some(json!("hi")),
            Ref::Var("Z") => Some(Value::Null),
            Ref::Var("run.id") => Some(json!("r1")),
            Ref::Var("O") => Some(json!({ "a": 1 })),
            _ => None,
        }
    }

    /// Expands with [`lookup`].
    fn exp(v: Value) -> Expanded {
        expand(&v, &mut lookup)
    }

    /// Text, variables, built-ins and secrets are told apart.
    #[test]
    fn parses_pieces() {
        assert_eq!(
            parse("a${N}b${run.id}${secret:K}").expect("parse"),
            [
                Piece::Text("a"),
                Piece::Ref(Ref::Var("N")),
                Piece::Text("b"),
                Piece::Ref(Ref::Var("run.id")),
                Piece::Ref(Ref::Secret("K")),
            ]
        );
        assert_eq!(parse("").expect("parse"), []);
    }

    /// `$${` is a literal `${`; a lone `$` stays (SQL `$1`, regex `$`).
    #[test]
    fn dollar_without_brace_and_escape_stay_text() {
        let text = |s| {
            parse(s)
                .expect("parse")
                .into_iter()
                .map(|p| match p {
                    Piece::Text(t) => t.to_owned(),
                    Piece::Ref(r) => format!("<{}>", r.written()),
                })
                .collect::<String>()
        };
        assert_eq!(
            text("where id = $1 and x like 'a$'"),
            "where id = $1 and x like 'a$'"
        );
        assert_eq!(text("$${N} is ${N}"), "${N} is <N>");
        assert_eq!(text("$$x"), "$$x");
    }

    /// Unclosed braces and bad names are errors.
    #[test]
    fn rejects_bad_templates() {
        assert_eq!(parse("a${N"), Err(TemplateError::Unclosed));
        for bad in [
            "${}",
            "${a b}",
            "${1x}",
            "${a.}",
            "${secret:}",
            "${secret:a-b}",
            "${a-b}",
        ] {
            assert!(
                matches!(parse(bad), Err(TemplateError::BadName(_))),
                "{bad}"
            );
        }
    }

    /// A lone reference keeps its type; embedded ones become text.
    #[test]
    fn whole_reference_keeps_type() {
        assert_eq!(exp(json!("${N}")).value, json!(5));
        assert_eq!(exp(json!("${O}")).value, json!({ "a": 1 }));
        assert_eq!(
            exp(json!("n=${N} s=${S} z=${Z} o=${O}")).value,
            json!("n=5 s=hi z= o={\"a\":1}")
        );
        assert_eq!(exp(json!("$${N}")).value, json!("${N}"));
        assert_eq!(exp(json!(3)).value, json!(3));
        assert_eq!(exp(json!("plain")).value, json!("plain"));
    }

    /// Unknown references stay as written and are listed with their path.
    #[test]
    fn lists_missing_with_paths() {
        let e =
            exp(json!({ "a": ["${N}", "x ${NOPE} ${secret:K}"], "b": "${GONE}", "c": "${bad" }));
        assert_eq!(
            e.value,
            json!({ "a": [5, "x ${NOPE} ${secret:K}"], "b": "${GONE}", "c": "${bad" })
        );
        let missing: Vec<_> = e.missing.iter().map(|(p, n)| format!("{p}={n}")).collect();
        assert_eq!(missing, ["a[1]=NOPE", "a[1]=secret:K", "b=GONE"]);
    }

    /// Only real references count.
    #[test]
    fn detects_references() {
        assert!(has_refs(&json!({ "a": [1, "x${N}"] })));
        assert!(!has_refs(&json!({ "a": [1, "$${N}", "$1", "${bad"] })));
        assert!(!has_refs(&json!(true)));
    }

    /// Malformed templates in node and task configs are reported at their key.
    #[test]
    fn checks_step_configs() {
        let p = crate::fixtures::yaml::<Definition>(
            "apiVersion: smeltd/v1\nkind: Pipeline\nname: p\nnodes:\n  - { id: a, type: t, sql: 'select ${x', opts: { list: [ok, '${a b}'] }, n: 1 }\n",
        );
        let ds = check_templates(&p);
        let got: Vec<_> = ds
            .iter()
            .map(|d| {
                (
                    d.location
                        .path
                        .as_ref()
                        .map(ToString::to_string)
                        .unwrap_or_default(),
                    d.summary.clone(),
                )
            })
            .collect();
        assert_eq!(got.len(), 2, "{got:?}");
        assert_eq!(got[0].0, "nodes[0].opts.list[1]");
        assert!(
            got[0].1.contains("\"${a b}\" is not a valid variable"),
            "{}",
            got[0].1
        );
        assert_eq!(got[1].0, "nodes[0].sql");
        assert!(got[1].1.contains("never closed"), "{}", got[1].1);
        assert_eq!(ds[0].location.step.as_deref(), Some("a"));
        let w = crate::fixtures::yaml::<Definition>(
            "apiVersion: smeltd/v1\nkind: Workflow\nname: w\ntasks:\n  - { id: t, type: x, file: '${' }\n",
        );
        assert_eq!(check_templates(&w).len(), 1);
    }

    /// `written` restores the text between the braces.
    #[test]
    fn written_form() {
        assert_eq!(Ref::Secret("K").written(), "secret:K");
        assert_eq!(Ref::Var("run.id").written(), "run.id");
    }
}
