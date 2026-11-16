//! Applies a [`RunContext`] to a definition: resolves parameters, then
//! replaces every `${...}` in step configs.

use std::collections::BTreeMap;

use serde_json::Value;
use smeltd_core::{Diagnostic, Diagnostics, KeyPath, PathSegment};
use smeltd_spec::Definition;
use smeltd_spec::vars::{self, BUILTINS, Ref};

use super::RunContext;

/// The definition as it will run: every reference in step configs replaced.
///
/// # Errors
/// Every parameter that is missing or doesn't fit its type, and every
/// reference that has no value, each with its key path.
pub(crate) fn prepare(def: &Definition, ctx: &RunContext) -> Result<Definition, Diagnostics> {
    let mut problems = Diagnostics::new();
    let params = resolve_params(def, ctx, &mut problems);
    let mut out = def.clone();
    let lookup = |r: Ref<'_>| match r {
        Ref::Var(n) if BUILTINS.contains(&n) => ctx.builtin(n, def.name()),
        Ref::Var(n) => params.get(n).cloned().or_else(|| ctx.given(n)),
        // Secrets have no store yet; every one is reported as missing.
        Ref::Secret(_) => None,
    };
    match &mut out {
        Definition::Pipeline(p) => {
            for (i, n) in p.nodes.iter_mut().enumerate() {
                let at = KeyPath::root().key("nodes").index(i);
                expand_config(&mut n.config, &n.id, "Node", &at, lookup, &mut problems);
            }
        }
        Definition::Workflow(w) => {
            for (i, t) in w.tasks.iter_mut().enumerate() {
                let at = KeyPath::root().key("tasks").index(i);
                expand_config(&mut t.config, &t.id, "Task", &at, lookup, &mut problems);
            }
        }
    }
    if problems.is_empty() {
        Ok(out)
    } else {
        Err(problems)
    }
}

/// True when config problem `d` is about a key whose value holds a `${...}`
/// reference: it can only be judged once the run's values are known.
/// Problems on other keys (typos, missing keys) are reported right away.
pub(crate) fn awaits_value(config: &BTreeMap<String, Value>, d: &Diagnostic) -> bool {
    let key = d
        .location
        .path
        .as_ref()
        .and_then(|p| match p.segments().first() {
            Some(PathSegment::Key(k)) => Some(k),
            _ => None,
        });
    key.and_then(|k| config.get(k)).is_some_and(vars::has_refs)
}

/// Every declared parameter's value for this run: the given value converted
/// to the declared type, else the default. Missing required parameters and
/// values of the wrong type are added to `problems`.
fn resolve_params(
    def: &Definition,
    ctx: &RunContext,
    problems: &mut Diagnostics,
) -> BTreeMap<String, Value> {
    let mut out = BTreeMap::new();
    for (name, p) in def.params() {
        let at = KeyPath::root().key("params").key(name);
        let value = match ctx.given(name) {
            Some(v) => match p.accept(name, v) {
                Ok(v) => v,
                Err(d) => {
                    problems.push(d.at_path(at));
                    continue;
                }
            },
            None if p.required => {
                problems.push(
                    Diagnostic::error(format!(
                        "Parameter \"{name}\" is required. Give it a value for the run."
                    ))
                    .with_detail(format!("param `{name}`: required, no value given"))
                    .at_path(at),
                );
                continue;
            }
            None => p.default.clone().unwrap_or(Value::Null),
        };
        out.insert(name.clone(), value);
    }
    out
}

/// Expands one step config in place; references without a value are
/// reported at their key, below `at`.
fn expand_config(
    config: &mut BTreeMap<String, Value>,
    id: &str,
    what: &str,
    at: &KeyPath,
    mut lookup: impl FnMut(Ref<'_>) -> Option<Value>,
    problems: &mut Diagnostics,
) {
    for (key, v) in config.iter_mut() {
        if !vars::has_refs(v) {
            continue;
        }
        let e = vars::expand(v, &mut lookup);
        *v = e.value;
        for (path, written) in e.missing {
            problems.push(missing(what, id, &written).at_path(at.clone().key(key).join(&path)));
        }
    }
}

/// The problem for a reference with no value.
fn missing(what: &str, id: &str, written: &str) -> Diagnostic {
    let fix = if let Some(name) = written.strip_prefix("secret:") {
        format!("Store the secret \"{name}\" first.")
    } else if BUILTINS.contains(&written) {
        format!("\"{written}\" is only known when the run has one.")
    } else {
        "Declare it under \"params\", give it for the run, or set it in the environment.".to_owned()
    };
    Diagnostic::error(format!(
        "{what} \"{id}\": \"${{{written}}}\" has no value. {fix}"
    ))
    .with_detail(format!("unresolved reference `${{{written}}}`"))
    .at_step(id)
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    /// Parses a definition without checks.
    fn def(src: &str) -> Definition {
        Definition::parse(src).expect("parse")
    }

    /// A context without process variables.
    fn ctx() -> RunContext {
        RunContext::new().with_process_env([("FROM_ENV".to_owned(), "e".to_owned())])
    }

    /// Summaries and paths of every problem.
    fn problems(ds: &Diagnostics) -> Vec<(String, String)> {
        ds.iter()
            .map(|d| {
                let path = d.location.path.as_ref().map(ToString::to_string);
                (path.unwrap_or_default(), d.summary.clone())
            })
            .collect()
    }

    /// Params, built-ins and given values all reach the config.
    #[test]
    fn expands_every_source() {
        let d = def(
            "apiVersion: smeltd/v1\nkind: Pipeline\nname: p\nparams:\n  A: { type: integer, default: 2 }\n  O: { type: string }\nnodes:\n  - { id: n, type: t, a: '${A}', s: '${run.name}/${FROM_ENV}/${O}', plain: 1 }\n",
        );
        let Definition::Pipeline(p) = prepare(&d, &ctx()).expect("ok") else {
            panic!("pipeline");
        };
        let c = &p.nodes[0].config;
        assert_eq!(c["a"], json!(2));
        assert_eq!(c["s"], json!("p/e/"));
        assert_eq!(c["plain"], json!(1));
    }

    /// Workflow task configs are expanded too.
    #[test]
    fn expands_task_configs() {
        let d = def(
            "apiVersion: smeltd/v1\nkind: Workflow\nname: w\ntasks:\n  - { id: t, type: x, f: '${FROM_ENV}' }\n",
        );
        let Definition::Workflow(w) = prepare(&d, &ctx()).expect("ok") else {
            panic!("workflow");
        };
        assert_eq!(w.tasks[0].config["f"], json!("e"));
        let d = def(
            "apiVersion: smeltd/v1\nkind: Workflow\nname: w\ntasks:\n  - { id: t, type: x, f: ['${NOPE}'] }\n",
        );
        let ds = prepare(&d, &ctx()).expect_err("missing");
        assert_eq!(problems(&ds)[0].0, "tasks[0].f[0]");
        assert!(problems(&ds)[0].1.starts_with("Task \"t\""));
    }

    /// Every problem is listed, each at its key, with a fitting hint.
    #[test]
    fn reports_every_problem() {
        let d = def(
            "apiVersion: smeltd/v1\nkind: Pipeline\nname: p\nparams:\n  R: { type: integer, required: true }\n  I: { type: integer }\nnodes:\n  - { id: n, type: t, a: '${X} ${secret:K}', b: '${project.dir}' }\n",
        );
        let c = ctx().with_params([("I".to_owned(), json!("x"))]);
        let ds = prepare(&d, &c).expect_err("problems");
        let got = problems(&ds);
        assert_eq!(got.len(), 5, "{got:?}");
        assert_eq!(got[0].0, "params.I");
        assert!(got[0].1.contains("must be a whole number"));
        assert_eq!(got[1].0, "params.R");
        assert!(got[1].1.contains("is required"));
        assert_eq!(got[2].0, "nodes[0].a");
        assert!(
            got[2].1.ends_with("or set it in the environment."),
            "{}",
            got[2].1
        );
        assert!(got[3].1.contains("Store the secret \"K\""));
        assert_eq!(got[4].0, "nodes[0].b");
        assert!(got[4].1.contains("only known when the run has one"));
    }

    /// Only problems on keys holding a reference wait for the run.
    #[test]
    fn problems_awaiting_values() {
        let c = BTreeMap::from([
            ("a".to_owned(), json!(["${A}"])),
            ("b".to_owned(), json!("$1")),
        ]);
        let at = |p: KeyPath| Diagnostic::error("x").at_path(p);
        assert!(awaits_value(&c, &at(KeyPath::root().key("a").index(0))));
        assert!(!awaits_value(&c, &at(KeyPath::root().key("b"))));
        assert!(!awaits_value(&c, &at(KeyPath::root().key("zz"))));
        assert!(!awaits_value(&c, &at(KeyPath::root().index(0))));
        assert!(!awaits_value(&c, &Diagnostic::error("no path")));
    }
}
