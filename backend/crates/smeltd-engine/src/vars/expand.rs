//! Applies a [`RunContext`] to a definition: resolves parameters, then
//! replaces every `${...}` in step configs and puts in the connection
//! files they name.

use std::collections::BTreeMap;

use serde_json::Value;
use smeltd_core::{Diagnostic, Diagnostics, KeyPath, PathSegment};
use smeltd_spec::Definition;
use smeltd_spec::vars::{self, BUILTINS, Ref};

use super::RunContext;

/// Hides the secret values of a run in a problem; cheap to clone and to
/// move into spawned work, unlike [`Prepared`].
pub(crate) type Hider = std::sync::Arc<dyn Fn(&mut Diagnostic) + Send + Sync>;

/// A definition ready to run, plus the secret values put into it.
pub(crate) struct Prepared {
    /// The definition with every reference replaced.
    pub def: Definition,
    /// Secret values used, longest first, so messages can hide them.
    secrets: Vec<String>,
    /// Variables running steps can read and set.
    pub vars: std::sync::Arc<super::RunVars>,
}

impl std::fmt::Debug for Prepared {
    /// Shows the definition and how many secrets were used, never their values.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Prepared")
            .field("def", &self.def)
            .field("secrets", &self.secrets.len())
            .finish()
    }
}

impl Prepared {
    /// Replaces every secret value used by this run with `***` in the
    /// summaries and details of `ds`: config checks and step errors may quote
    /// a config value, and a secret must never reach a report or a log.
    pub fn hide(&self, ds: &mut Diagnostics) {
        for d in ds.iter_mut() {
            self.hide_diagnostic(d);
        }
    }

    /// [`Prepared::hide`] for one problem.
    pub fn hide_diagnostic(&self, d: &mut Diagnostic) {
        hide_in(&self.secrets, d);
    }

    /// [`Prepared::hide_diagnostic`] as a value that outlives `self`, for
    /// work running on its own tokio task.
    pub fn hider(&self) -> Hider {
        let secrets = self.secrets.clone();
        std::sync::Arc::new(move |d| hide_in(&secrets, d))
    }
}

/// Replaces every one of `secrets` with `***` in the summary and detail of `d`.
fn hide_in(secrets: &[String], d: &mut Diagnostic) {
    if secrets.is_empty() {
        return;
    }
    let hide = |text: &str| {
        secrets
            .iter()
            .fold(text.to_owned(), |t, s| t.replace(s.as_str(), "***"))
    };
    d.summary = hide(&d.summary);
    if let Some(detail) = &d.detail {
        d.detail = Some(hide(detail));
    }
}

/// The definition as it will run: every reference in step configs replaced.
///
/// # Errors
/// Every parameter that is missing or doesn't fit its type, and every
/// reference that has no value or can't be read, each with its key path.
pub(crate) fn prepare(def: &Definition, ctx: &RunContext) -> Result<Prepared, Diagnostics> {
    let mut problems = Diagnostics::new();
    let params = resolve_params(def, ctx, &mut problems);
    let mut out = def.clone();
    let mut used = Vec::new();
    let mut unreadable = BTreeMap::new();
    let mut lookup = |r: Ref<'_>| match r {
        Ref::Var(n) if BUILTINS.contains(&n) => ctx.builtin(n, def.name()),
        Ref::Var(n) => params.get(n).cloned().or_else(|| ctx.given(n)),
        Ref::Secret(n) => match ctx.secrets.get(n) {
            Ok(v) => {
                let v = v?;
                // Empty values can't be hidden without mangling every message.
                if !v.is_empty() && !used.contains(&v) {
                    used.push(v.clone());
                }
                Some(Value::String(v))
            }
            Err(e) => {
                unreadable.insert(n.to_owned(), e.to_string());
                None
            }
        },
    };
    match &mut out {
        Definition::Pipeline(p) => {
            for (i, n) in p.nodes.iter_mut().enumerate() {
                let at = KeyPath::root().key("nodes").index(i);
                let step = Step {
                    id: &n.id,
                    what: "Node",
                    at: &at,
                };
                expand_config(&mut n.config, &step, &mut lookup, &mut problems);
                resolve_files(
                    &mut n.config,
                    &n.id,
                    "Node",
                    &at,
                    ctx,
                    &mut lookup,
                    &mut problems,
                );
            }
        }
        Definition::Workflow(w) => {
            for (i, t) in w.tasks.iter_mut().enumerate() {
                let at = KeyPath::root().key("tasks").index(i);
                let step = Step {
                    id: &t.id,
                    what: "Task",
                    at: &at,
                };
                expand_config(&mut t.config, &step, &mut lookup, &mut problems);
                resolve_files(
                    &mut t.config,
                    &t.id,
                    "Task",
                    &at,
                    ctx,
                    &mut lookup,
                    &mut problems,
                );
            }
        }
    }
    for d in problems.iter_mut() {
        explain_unreadable(d, &unreadable);
    }
    if !problems.is_empty() {
        return Err(problems);
    }
    used.sort_by_key(|v| std::cmp::Reverse(v.len()));
    let vars = super::RunVars::new(ctx.clone(), params, def.name().to_owned());
    Ok(Prepared {
        def: out,
        secrets: used,
        vars: std::sync::Arc::new(vars),
    })
}

/// Puts the connection and storage files a step names into its config,
/// adding problems at their keys.
fn resolve_files(
    config: &mut BTreeMap<String, Value>,
    id: &str,
    what: &'static str,
    at: &KeyPath,
    ctx: &RunContext,
    lookup: &mut dyn FnMut(Ref<'_>) -> Option<Value>,
    problems: &mut Diagnostics,
) {
    use crate::connections::resolve::{
        At, COMPARE_CONNECTION, CONNECTION, REFERENCE_CONNECTION, resolve_as,
    };
    let dir = ctx.project_dir.as_deref();
    for kind in [
        &CONNECTION,
        &REFERENCE_CONNECTION,
        &COMPARE_CONNECTION,
        &crate::vfs::STORAGE,
    ] {
        let at = At {
            id,
            what,
            path: at.clone().key(kind.key),
        };
        resolve_as(kind, config, dir, &at, lookup, problems);
    }
}

/// Rewrites a "has no value" problem about a secret the store holds but
/// can't decrypt, so the user fixes the key instead of re-adding the secret.
fn explain_unreadable(d: &mut Diagnostic, unreadable: &BTreeMap<String, String>) {
    let Some(name) = d
        .detail
        .as_deref()
        .and_then(|t| t.strip_prefix("unresolved reference `${secret:"))
        .and_then(|t| t.strip_suffix("}`"))
    else {
        return;
    };
    if let Some(why) = unreadable.get(name) {
        d.summary = d.summary.replace(
            &format!("has no value. Store the secret \"{name}\" first."),
            "can't be read. Check the master key of the secret store.",
        );
        d.detail = Some(why.clone());
    }
}

/// The step whose config is being expanded, for problem messages.
struct Step<'a> {
    /// Step id.
    id: &'a str,
    /// `Node` or `Task`.
    what: &'a str,
    /// Key path of the step in the file.
    at: &'a KeyPath,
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
/// reported at their key, below the step's path.
fn expand_config(
    config: &mut BTreeMap<String, Value>,
    step: &Step<'_>,
    lookup: &mut dyn FnMut(Ref<'_>) -> Option<Value>,
    problems: &mut Diagnostics,
) {
    for (key, v) in config.iter_mut() {
        if !vars::has_refs(v) {
            continue;
        }
        let e = vars::expand(v, lookup);
        *v = e.value;
        for (path, written) in e.missing {
            let at = step.at.clone().key(key).join(&path);
            problems.push(missing(step.what, step.id, &written).at_path(at));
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
        let Definition::Pipeline(p) = prepare(&d, &ctx()).expect("ok").def else {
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
        let Definition::Workflow(w) = prepare(&d, &ctx()).expect("ok").def else {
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

    /// A context whose store holds `PW`, plus one with the wrong key.
    fn with_store() -> (RunContext, RunContext) {
        use crate::secrets::{MasterKey, SecretStore, Secrets};
        let path = std::env::temp_dir().join(format!("smeltd-expand-{}.json", std::process::id()));
        let mut s = SecretStore::open(path)
            .expect("open")
            .with_key(MasterKey::generate());
        s.set("PW", "hunter2").expect("set");
        let wrong = s.clone().with_key(MasterKey::generate());
        let ctx = |s| ctx().with_secrets(Secrets::new([], Some(std::sync::Arc::new(s))));
        (ctx(s), ctx(wrong))
    }

    /// `${secret:NAME}` reads the store; the run remembers the values so
    /// messages can hide them.
    #[test]
    fn expands_secrets() {
        let d = def(
            "apiVersion: smeltd/v1\nkind: Pipeline\nname: p\nnodes:\n  - { id: n, type: t, p: '${secret:PW}', u: 'x:${secret:PW}@h' }\n",
        );
        let (good, wrong) = with_store();
        let ready = prepare(&d, &good).expect("ok");
        let Definition::Pipeline(p) = &ready.def else {
            panic!("pipeline");
        };
        assert_eq!(p.nodes[0].config["p"], json!("hunter2"));
        assert_eq!(p.nodes[0].config["u"], json!("x:hunter2@h"));
        let mut ds = Diagnostics::from(
            Diagnostic::error("bad `hunter2` value").with_detail("hunter2hunter2"),
        );
        ready.hide(&mut ds);
        let hidden = ds.first_error().expect("one");
        assert_eq!(hidden.summary, "bad `***` value");
        assert_eq!(hidden.detail.as_deref(), Some("******"));
        let mut hid = Diagnostic::error("pw hunter2").with_detail("x");
        (ready.hider())(&mut hid);
        assert_eq!(
            (hid.summary.as_str(), hid.detail.as_deref()),
            ("pw ***", Some("x"))
        );
        assert!(format!("{ready:?}").ends_with("secrets: 1 }"));
        let ds = prepare(&d, &wrong).expect_err("wrong key");
        let got = problems(&ds);
        assert_eq!(got.len(), 2, "{got:?}");
        assert_eq!(got[0].0, "nodes[0].p");
        assert_eq!(got[1].0, "nodes[0].u");
        assert!(got[0].1.contains("can't be read"), "{}", got[0].1);
        assert!(!format!("{ds:?}").contains("hunter2"));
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
