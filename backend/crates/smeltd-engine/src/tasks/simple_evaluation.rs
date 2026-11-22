//! `simple_evaluation` task: checks a condition on variables or a record.
//!
//! ```yaml
//! - id: any_rows
//!   type: simple_evaluation
//!   variables:
//!     - { name: rows, variable: ROWS, type: integer }
//!   condition: { field: rows, op: gt, value: 0 }
//! ```
//!
//! The task succeeds when the condition holds and fails when it doesn't (or
//! is unknown because of a null), so `on_success` and `on_failure` edges
//! pick the next task. The condition is the one `filter_records` uses.
//!
//! Variables are read when the task runs, so values set earlier in the run
//! count; each becomes a field of the record the condition sees. With
//! `for_each_record`, that record also holds the fields of the current
//! record. The previous result is handed on unchanged.

use std::collections::HashSet;

use arrow_array::Array;
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use crate::condition::{Condition, Rule};
use crate::nodes::get_variables::{VariableField, check_field, read};
use crate::registry::{Category, TaskSpec};
use crate::workflow::{Task, TaskContext, TaskFuture};

/// `simple_evaluation`: succeeds only when a condition holds.
pub struct SimpleEvaluation;

/// Config of [`SimpleEvaluation`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SimpleEvaluationConfig {
    /// Variables to check, each as a typed field of the checked record.
    #[serde(default)]
    pub variables: Vec<VariableField>,
    /// Condition on those fields (and the current record's, per record).
    pub condition: Condition,
}

/// Runnable [`SimpleEvaluation`]: the checked variables and compiled rule.
struct Evaluation {
    /// Variables read into fields at each run.
    variables: Vec<VariableField>,
    /// The condition, compiled.
    rule: Rule,
}

impl TaskSpec for SimpleEvaluation {
    const TYPE: &'static str = "simple_evaluation";
    const CATEGORY: Category = Category::Conditions;
    const ICON: &'static str = "scale";
    type Config = SimpleEvaluationConfig;
    const DESCRIPTION: &'static str = "Checks a condition on variables or a record.";
    const EXAMPLE: &'static str = r#"- id: any_rows
  type: simple_evaluation
  variables:
    - { name: rows, variable: ROWS, type: integer }
  condition: { field: rows, op: gt, value: 0 }
"#;

    /// Checks the variable fields and compiles the condition, so their
    /// problems show while validating.
    fn build(c: SimpleEvaluationConfig) -> Result<Box<dyn Task>, Diagnostic> {
        let root = KeyPath::root().key("variables");
        let mut seen = HashSet::new();
        for (i, f) in c.variables.iter().enumerate() {
            check_field(f, &root.clone().index(i), &mut seen)?;
        }
        let rule = c
            .condition
            .compile()
            .map_err(|d| d.under(&KeyPath::root().key("condition")))?;
        Ok(Box::new(Evaluation {
            variables: c.variables,
            rule,
        }))
    }
}

impl Evaluation {
    /// Whether the condition holds now (a null result counts as not).
    ///
    /// # Errors
    /// A variable that doesn't fit its type, or a condition naming a field
    /// the record lacks or can't compare.
    fn holds(&self, cx: &TaskContext) -> Result<bool, Diagnostic> {
        let stamp = read(&self.variables, &cx.vars, &KeyPath::root().key("variables"))?;
        let record = match &cx.record {
            Some(r) => stamp.on(r)?,
            None => stamp.record()?,
        };
        let condition = KeyPath::root().key("condition");
        let mask = self
            .rule
            .bind(record.schema_ref())
            .and_then(|m| m.mask(&record))
            .map_err(|d| d.under(&condition))?;
        Ok(!mask.is_empty() && mask.is_valid(0) && mask.value(0))
    }
}

impl Task for Evaluation {
    /// Succeeds handing the previous result on when the condition holds,
    /// fails otherwise.
    fn run(&self, cx: TaskContext) -> TaskFuture {
        let outcome = self.holds(&cx);
        Box::pin(async move {
            if outcome? {
                Ok(super::handed_on(&cx))
            } else {
                Err(Diagnostic::error("The condition is not met."))
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use super::*;

    /// Summary and config path of the build problem for `config`.
    fn error(config: Value) -> (String, String) {
        let c = serde_json::from_value(config).expect("config shape");
        match SimpleEvaluation::build(c) {
            Ok(_) => panic!("expected an error"),
            Err(d) => (d.summary, d.location.path.expect("path").to_string()),
        }
    }

    /// Field and condition problems are found while building, at their paths.
    #[test]
    fn build_errors() {
        let cond = json!({"field": "a", "op": "eq", "value": 1});
        let (msg, at) = error(json!({"variables": [
            {"name": "a", "variable": "A"}, {"name": "a", "variable": "B"}], "condition": cond}));
        assert!(msg.contains("added twice"), "{msg}");
        assert_eq!(at, "variables[1].name");
        let (msg, at) =
            error(json!({"variables": [{"name": "a", "variable": ""}], "condition": cond}));
        assert!(msg.contains("Say which variable"), "{msg}");
        assert_eq!(at, "variables[0].variable");
        let (msg, at) = error(json!({"condition": {"field": "a"}}));
        assert!(msg.contains("needs \"op\""), "{msg}");
        assert_eq!(at, "condition.op");
        let ok = json!({"condition": {"field": "a", "op": "is_null"}});
        assert!(SimpleEvaluation::build(serde_json::from_value(ok).expect("shape")).is_ok());
    }
}
