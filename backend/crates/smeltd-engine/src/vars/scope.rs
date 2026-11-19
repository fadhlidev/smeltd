//! The variables a running step can read and set: [`RunVars`].

use std::collections::BTreeMap;
use std::sync::PoisonError;

use serde_json::Value;
use smeltd_spec::vars::BUILTINS;

use super::RunContext;

/// Variable values of one run as steps see them while running: built-ins,
/// declared parameters (already typed), values given from outside, and
/// values set by earlier steps. Never secrets.
#[derive(Debug, Clone)]
pub struct RunVars {
    /// Where given values, built-ins and set values come from.
    ctx: RunContext,
    /// Declared parameters with their resolved values.
    params: BTreeMap<String, Value>,
    /// Name of the definition being run (`${run.name}`).
    run_name: String,
}

impl Default for RunVars {
    /// Variables of a fresh run with nothing given and no process variables.
    fn default() -> Self {
        Self::new(
            RunContext::new().with_process_env(std::iter::empty::<(String, String)>()),
            BTreeMap::new(),
            String::new(),
        )
    }
}

impl RunVars {
    /// Variables of a run of `run_name` under `ctx` with resolved `params`.
    pub fn new(ctx: RunContext, params: BTreeMap<String, Value>, run_name: String) -> Self {
        Self {
            ctx,
            params,
            run_name,
        }
    }

    /// The value of `name`, or `None` when it has none: a built-in, else a
    /// value set during the run, else the declared parameter, else a given
    /// value (run value, environment file, process environment).
    pub fn get(&self, name: &str) -> Option<Value> {
        if BUILTINS.contains(&name) {
            return self.ctx.builtin(name, &self.run_name);
        }
        self.ctx
            .set_value(name)
            .or_else(|| self.params.get(name).cloned())
            .or_else(|| self.ctx.given(name))
    }

    /// Where the file named `file` in a step config is (see
    /// [`RunContext::locate`]).
    ///
    /// # Errors
    /// A relative name when the run has no folder to start from.
    pub fn locate(&self, file: &str) -> Result<std::path::PathBuf, smeltd_core::Diagnostic> {
        self.ctx.locate(file)
    }

    /// Sets `name` for the rest of the run: steps prepared after this (later
    /// workflow tasks, pipelines they run) read the new value.
    pub fn set(&self, name: &str, value: Value) {
        self.ctx.set_value_to(name, value);
    }
}

impl RunContext {
    /// The value set for `name` during this run, if any.
    pub(super) fn set_value(&self, name: &str) -> Option<Value> {
        self.set
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(name)
            .cloned()
    }

    /// Sets `name` for the rest of this run, in every clone of the context.
    pub(crate) fn set_value_to(&self, name: &str, value: Value) {
        self.set
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(name.to_owned(), value);
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    /// A context with one process variable `P`.
    fn ctx() -> RunContext {
        RunContext::new().with_process_env([("P".to_owned(), "proc".to_owned())])
    }

    /// Built-ins win, then set values, then parameters, then given values.
    #[test]
    fn lookup_order() {
        let params = BTreeMap::from([("A".to_owned(), json!(2)), ("P".to_owned(), json!("param"))]);
        let v = RunVars::new(ctx(), params, "demo".into());
        assert_eq!(v.get("run.name"), Some(json!("demo")));
        assert_eq!(v.get("A"), Some(json!(2)));
        assert_eq!(v.get("P"), Some(json!("param")));
        assert_eq!(v.get("nope"), None);
        v.set("P", json!("set"));
        v.set("run.name", json!("x"));
        assert_eq!(v.get("P"), Some(json!("set")));
        assert_eq!(v.get("run.name"), Some(json!("demo")));
    }

    /// A value set through one clone of the context is seen by every clone,
    /// and by values given to later preparations.
    #[test]
    fn set_values_are_shared_by_the_run() {
        let c = ctx();
        let v = RunVars::new(
            c.clone().with_definition_dir("/x"),
            BTreeMap::new(),
            "a".into(),
        );
        v.set("N", json!(5));
        assert_eq!(c.given("N"), Some(json!(5)));
        assert_eq!(
            RunVars::new(c, BTreeMap::new(), "b".into()).get("N"),
            Some(json!(5))
        );
        assert_eq!(ctx().given("N"), None, "another run doesn't see it");
    }

    /// The default has no process variables.
    #[test]
    fn default_is_empty() {
        let v = RunVars::default();
        assert_eq!(v.get("PATH"), None);
        assert!(v.get("run.id").is_some());
    }
}
