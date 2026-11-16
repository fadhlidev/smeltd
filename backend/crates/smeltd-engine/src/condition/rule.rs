//! Stage 1: [`Condition`] (YAML) checked and compiled into a [`Rule`].

use regex::Regex;
use smeltd_core::{Diagnostic, KeyPath};

use super::{Condition, Op};
use crate::types::Format;

/// A checked condition. Field names are still names: they become columns in
/// [`super::bind`], once the incoming fields are known.
#[derive(Debug, Clone)]
pub enum Rule {
    /// Every inner rule holds. Never empty.
    All(Vec<Rule>),
    /// At least one inner rule holds. Never empty.
    Any(Vec<Rule>),
    /// The inner rule does not hold.
    Not(Box<Rule>),
    /// A test on one field.
    Leaf(Leaf),
}

/// A test on one field.
#[derive(Debug, Clone)]
pub struct Leaf {
    /// Field the test reads.
    pub field: String,
    /// What is checked.
    pub test: Test,
    /// Where the leaf sits in the config, for messages found while binding.
    pub at: KeyPath,
}

/// What a [`Leaf`] checks.
#[derive(Debug, Clone)]
pub enum Test {
    /// The field is empty.
    Null,
    /// The field is not empty.
    NotNull,
    /// Ordered or equality comparison.
    Compare(Cmp, Operand),
    /// Equal to one of the values (as text, read in the field's type).
    In(Vec<String>, Format),
    /// Text test against a fixed text.
    Text(TextOp, String),
    /// Text matches the compiled regular expression.
    Matches(Regex),
}

/// Comparison of [`Test::Compare`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Cmp {
    /// Equal.
    Eq,
    /// Not equal.
    Ne,
    /// Less than.
    Lt,
    /// Less than or equal.
    Le,
    /// Greater than.
    Gt,
    /// Greater than or equal.
    Ge,
}

/// Text test of [`Test::Text`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TextOp {
    /// Contains the text.
    Contains,
    /// Starts with the text.
    StartsWith,
    /// Ends with the text.
    EndsWith,
}

/// Right-hand side of a comparison.
#[derive(Debug, Clone)]
pub enum Operand {
    /// A fixed value as text, read in the field's type with `format`.
    Value(String, Format),
    /// Another field of the same record.
    Field(String),
}

impl Condition {
    /// Checks the condition and compiles it. Paths in errors are relative to
    /// the condition (the caller places them with [`Diagnostic::under`]).
    ///
    /// # Errors
    /// The first problem: no or several kinds set, an empty group, a missing
    /// `op`, a `value` that doesn't fit the `op`, or a bad regular expression.
    pub fn compile(&self) -> Result<Rule, Diagnostic> {
        self.compile_at(&KeyPath::root())
    }

    /// [`Condition::compile`] for a condition found at `at`.
    fn compile_at(&self, at: &KeyPath) -> Result<Rule, Diagnostic> {
        let kinds: Vec<&str> = [
            ("all", self.all.is_some()),
            ("any", self.any.is_some()),
            ("not", self.not.is_some()),
            ("field", self.field.is_some()),
        ]
        .into_iter()
        .filter_map(|(k, set)| set.then_some(k))
        .collect();
        match kinds.as_slice() {
            [] => Err(Diagnostic::error(
                "A condition needs one of \"all\", \"any\", \"not\" or \"field\".",
            )
            .at_path(at.clone())),
            [_] => self.compile_one(at),
            [a, b, ..] => Err(Diagnostic::error(format!(
                "A condition can use only one of \"all\", \"any\", \"not\" or \"field\", but \"{a}\" and \"{b}\" are both set."
            ))
            .with_detail("nest them, e.g. all: [{ field: ... }, { any: [...] }]")
            .at_path(at.clone().key(*b))),
        }
    }

    /// Compiles a condition with exactly one kind set.
    fn compile_one(&self, at: &KeyPath) -> Result<Rule, Diagnostic> {
        if self.field.is_none() {
            self.no_leaf_keys(at)?;
        }
        if let Some(list) = &self.all {
            return Ok(Rule::All(group(list, "all", at)?));
        }
        if let Some(list) = &self.any {
            return Ok(Rule::Any(group(list, "any", at)?));
        }
        if let Some(inner) = &self.not {
            return Ok(Rule::Not(Box::new(
                inner.compile_at(&at.clone().key("not"))?,
            )));
        }
        let field = self.field.clone().unwrap_or_default();
        if field.is_empty() {
            return Err(
                Diagnostic::error("\"field\" needs a field name.").at_path(at.clone().key("field"))
            );
        }
        Ok(Rule::Leaf(Leaf {
            test: self.test(at)?,
            field,
            at: at.clone(),
        }))
    }

    /// Fails when a group or `not` also carries comparison keys.
    fn no_leaf_keys(&self, at: &KeyPath) -> Result<(), Diagnostic> {
        let stray = [
            ("op", self.op.is_some()),
            ("value", self.value.is_some()),
            ("other", self.other.is_some()),
            ("format", self.format != Format::default()),
        ]
        .into_iter()
        .find_map(|(k, set)| set.then_some(k));
        match stray {
            None => Ok(()),
            Some(k) => Err(Diagnostic::error(format!(
                "\"{k}\" belongs next to \"field\", not in an \"all\", \"any\" or \"not\" condition."
            ))
            .at_path(at.clone().key(k))),
        }
    }

    /// The test of a leaf: `op` with what it needs.
    fn test(&self, at: &KeyPath) -> Result<Test, Diagnostic> {
        let Some(op) = self.op else {
            return Err(
                Diagnostic::error("A condition on a field needs \"op\", e.g. op: eq.")
                    .at_path(at.clone().key("op")),
            );
        };
        match op {
            Op::IsNull | Op::IsNotNull => {
                self.nothing_else(op, at)?;
                Ok(if op == Op::IsNull {
                    Test::Null
                } else {
                    Test::NotNull
                })
            }
            Op::Eq | Op::Ne | Op::Lt | Op::Le | Op::Gt | Op::Ge => {
                let cmp = match op {
                    Op::Eq => Cmp::Eq,
                    Op::Ne => Cmp::Ne,
                    Op::Lt => Cmp::Lt,
                    Op::Le => Cmp::Le,
                    Op::Gt => Cmp::Gt,
                    _ => Cmp::Ge,
                };
                Ok(Test::Compare(cmp, self.operand(op, at)?))
            }
            Op::In => self.list(at),
            Op::Contains | Op::StartsWith | Op::EndsWith | Op::Matches => self.text(op, at),
        }
    }

    /// Fails when `value` or `other` is set for an op that takes neither.
    fn nothing_else(&self, op: Op, at: &KeyPath) -> Result<(), Diagnostic> {
        for (k, set) in [
            ("value", self.value.is_some()),
            ("other", self.other.is_some()),
        ] {
            if set {
                return Err(Diagnostic::error(format!(
                    "\"{}\" takes no \"{k}\". Remove it.",
                    op.name()
                ))
                .at_path(at.clone().key(k)));
            }
        }
        Ok(())
    }

    /// `value` or `other` (exactly one) of a comparison.
    fn operand(&self, op: Op, at: &KeyPath) -> Result<Operand, Diagnostic> {
        match (&self.value, &self.other) {
            (Some(_), Some(_)) => Err(Diagnostic::error(
                "Use either \"value\" or \"other\", not both.",
            )
            .at_path(at.clone().key("other"))),
            (None, Some(other)) if other.is_empty() => {
                Err(Diagnostic::error("\"other\" needs a field name.")
                    .at_path(at.clone().key("other")))
            }
            (None, Some(other)) => Ok(Operand::Field(other.clone())),
            (None, None) => Err(Diagnostic::error(format!(
                "\"{}\" needs a \"value\" (or \"other\" for another field).",
                op.name()
            ))
            .at_path(at.clone().key("value"))),
            (Some(v), None) => Ok(Operand::Value(
                text(v, &at.clone().key("value"))?,
                self.format.clone(),
            )),
        }
    }

    /// Values of `in`.
    fn list(&self, at: &KeyPath) -> Result<Test, Diagnostic> {
        let at_value = at.clone().key("value");
        if self.other.is_some() {
            return Err(
                Diagnostic::error("\"in\" takes a list in \"value\", not \"other\".")
                    .at_path(at.clone().key("other")),
            );
        }
        let items = match &self.value {
            Some(serde_json::Value::Array(items)) if !items.is_empty() => items,
            _ => {
                return Err(Diagnostic::error(
                    "\"in\" needs a list of values, e.g. value: [a, b].",
                )
                .at_path(at_value));
            }
        };
        let texts = items
            .iter()
            .enumerate()
            .map(|(i, v)| text(v, &at_value.clone().index(i)))
            .collect::<Result<_, _>>()?;
        Ok(Test::In(texts, self.format.clone()))
    }

    /// Text tests: `value` must be text.
    fn text(&self, op: Op, at: &KeyPath) -> Result<Test, Diagnostic> {
        let at_value = at.clone().key("value");
        if self.other.is_some() {
            return Err(Diagnostic::error(format!(
                "\"{}\" compares with a fixed text in \"value\", not \"other\".",
                op.name()
            ))
            .at_path(at.clone().key("other")));
        }
        let Some(serde_json::Value::String(s)) = &self.value else {
            return Err(
                Diagnostic::error(format!("\"{}\" needs a text \"value\".", op.name()))
                    .at_path(at_value),
            );
        };
        Ok(match op {
            Op::Contains => Test::Text(TextOp::Contains, s.clone()),
            Op::StartsWith => Test::Text(TextOp::StartsWith, s.clone()),
            Op::EndsWith => Test::Text(TextOp::EndsWith, s.clone()),
            _ => Test::Matches(Regex::new(s).map_err(|e| {
                Diagnostic::error(format!("\"{s}\" is not a valid regular expression."))
                    .with_detail(e.to_string())
                    .at_path(at_value)
            })?),
        })
    }
}

/// Compiles the members of an `all` / `any` list.
fn group(list: &[Condition], key: &str, at: &KeyPath) -> Result<Vec<Rule>, Diagnostic> {
    let at = at.clone().key(key);
    if list.is_empty() {
        return Err(
            Diagnostic::error(format!("\"{key}\" needs at least one condition.")).at_path(at),
        );
    }
    list.iter()
        .enumerate()
        .map(|(i, c)| c.compile_at(&at.clone().index(i)))
        .collect()
}

/// A single `value` as text, to be read in the field's type later.
fn text(v: &serde_json::Value, at: &KeyPath) -> Result<String, Diagnostic> {
    use serde_json::Value as J;
    match v {
        J::String(s) => Ok(s.clone()),
        J::Number(_) | J::Bool(_) => Ok(v.to_string()),
        J::Null => Err(Diagnostic::error(
            "A comparison with an empty value is never true. Use op: is_null instead.",
        )
        .at_path(at.clone())),
        J::Array(_) | J::Object(_) => Err(Diagnostic::error(
            "\"value\" must be a single value here, not a list or mapping.",
        )
        .at_path(at.clone())),
    }
}
