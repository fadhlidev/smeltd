//! `set_variables` task: sets run variables to fixed values.
//!
//! ```yaml
//! - id: setup
//!   type: set_variables
//!   variables:
//!     - { name: LIMIT, value: 100 }
//!     - { name: TARGET, value: "out/${today}.csv" }
//! ```
//!
//! Values are set when the task runs, for the rest of the run: the tasks
//! after it, and the pipelines they run, read them as `${LIMIT}` or with
//! `get_variables`. A set value wins over values given for the run.
//! `${...}` inside a value is replaced when the workflow starts, like any
//! other task config. The previous result is handed on unchanged.

use std::collections::HashSet;

use schemars::JsonSchema;
use serde::Deserialize;
use serde_json::Value;
use smeltd_core::{Diagnostic, KeyPath};

use crate::registry::{Category, TaskSpec};
use crate::vars::check_settable;
use crate::workflow::{Task, TaskContext, TaskFuture};

/// `set_variables`: sets run variables.
pub struct SetVariables;

/// Config of [`SetVariables`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SetVariablesConfig {
    /// Variables to set, in order.
    pub variables: Vec<Variable>,
}

/// One variable and its value.
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Variable {
    /// Variable name, without `${}`, e.g. `LIMIT`.
    pub name: String,
    /// Text, number, true/false or null.
    pub value: Value,
}

/// Runnable [`SetVariables`]: the checked names and values.
struct Setting(Vec<(String, Value)>);

impl TaskSpec for SetVariables {
    const TYPE: &'static str = "set_variables";
    const CATEGORY: Category = Category::General;
    const ICON: &'static str = "variable";
    type Config = SetVariablesConfig;
    const DESCRIPTION: &'static str = "Sets run variables to fixed values.";
    const EXAMPLE: &'static str = r#"- id: setup
  type: set_variables
  variables:
    - { name: LIMIT, value: 100 }
    - { name: TARGET, value: "out/${today}.csv" }
"#;

    /// Checks that there is something to set, names are settable and each
    /// is set once, and values are single values (not lists or maps).
    fn build(c: SetVariablesConfig) -> Result<Box<dyn Task>, Diagnostic> {
        let root = KeyPath::root().key("variables");
        if c.variables.is_empty() {
            return Err(Diagnostic::error("Add at least one variable.").at_path(root));
        }
        let mut seen = HashSet::new();
        for (i, v) in c.variables.iter().enumerate() {
            let at = root.clone().index(i);
            check_settable(&v.name).map_err(|d| d.at_path(at.clone().key("name")))?;
            if !seen.insert(v.name.as_str()) {
                return Err(Diagnostic::error(format!(
                    "\"{}\" is set twice. Set each variable once.",
                    v.name
                ))
                .at_path(at.key("name")));
            }
            if matches!(v.value, Value::Array(_) | Value::Object(_)) {
                return Err(Diagnostic::error(format!(
                    "\"{}\" needs a single value: text, a number, true/false or null.",
                    v.name
                ))
                .at_path(at.key("value")));
            }
        }
        Ok(Box::new(Setting(
            c.variables.into_iter().map(|v| (v.name, v.value)).collect(),
        )))
    }
}

impl Task for Setting {
    /// Sets every variable, then hands the previous result on.
    fn run(&self, cx: TaskContext) -> TaskFuture {
        for (name, value) in &self.0 {
            cx.run.set_value_to(name, value.clone());
        }
        Box::pin(async move { Ok(super::handed_on(&cx)) })
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::registry::TaskSpec;

    /// Summary and config path of the build problem for `config`.
    fn error(config: Value) -> (String, String) {
        let c = serde_json::from_value(config).expect("config shape");
        match SetVariables::build(c) {
            Ok(_) => panic!("expected an error"),
            Err(d) => (d.summary, d.location.path.expect("path").to_string()),
        }
    }

    /// Config problems are found while building, at their paths.
    #[test]
    fn build_errors() {
        assert_eq!(
            error(json!({"variables": []})),
            ("Add at least one variable.".into(), "variables".into())
        );
        let (msg, at) = error(json!({"variables": [{"name": "run.id", "value": 1}]}));
        assert!(msg.contains("set by smeltd itself"), "{msg}");
        assert_eq!(at, "variables[0].name");
        let (msg, at) = error(json!({"variables": [
            {"name": "A", "value": 1}, {"name": "A", "value": 2}]}));
        assert!(msg.contains("set twice"), "{msg}");
        assert_eq!(at, "variables[1].name");
        for bad in [json!([1]), json!({"a": 1})] {
            let (msg, at) = error(json!({"variables": [{"name": "A", "value": bad}]}));
            assert!(msg.contains("needs a single value"), "{msg}");
            assert_eq!(at, "variables[0].value");
        }
        let ok = json!({"variables": [{"name": "A", "value": null}, {"name": "_b", "value": "x"}]});
        assert!(SetVariables::build(serde_json::from_value(ok).expect("shape")).is_ok());
    }
}
