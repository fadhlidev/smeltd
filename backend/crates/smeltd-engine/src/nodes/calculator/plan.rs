//! A [`CalculatorConfig`] resolved against one set of incoming fields: where
//! each operand comes from, its casts and result type, prepared constants.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_arith::boolean::{not, or_kleene};
use arrow_array::{
    Array, ArrayRef, BooleanArray, Float64Array, Int64Array, RecordBatch, StringArray,
};
use arrow_schema::{DataType, Field, SchemaRef};
use arrow_select::filter::filter_record_batch;
use smeltd_core::{Diagnostic, KeyPath};
use smeltd_spec::suggest::hint;

use super::op::{self, Bound, Operand};
use super::{Calculation, CalculatorConfig};
use crate::nodes::append::{Appender, NewField};
use crate::pipeline::Rejection;

/// Error code of records dividing by 0.
pub const DIVISION_BY_ZERO: &str = "division_by_zero";

/// Where an operand's values come from.
#[derive(Debug, Clone, Copy)]
enum Source {
    /// Incoming column at this index.
    Input(usize),
    /// Field computed earlier, at this step index.
    Step(usize),
}

/// Second operand of a step.
enum Second {
    /// A column.
    Column(Source),
    /// A prepared one-value constant.
    Const(ArrayRef),
}

/// One computed field, ready to run.
struct Step {
    /// Field name, for messages.
    name: String,
    /// First operand.
    a: Source,
    /// Second operand, for binary ops.
    b: Option<Second>,
    /// Casts, kernel and result type.
    bound: Bound,
    /// Sent on (not `remove`).
    keep: bool,
}

/// The config bound to one set of incoming fields.
pub struct Plan {
    /// Incoming fields this plan was built for.
    input: SchemaRef,
    /// Steps, in config order.
    steps: Vec<Step>,
    /// Appends the kept fields.
    appender: Appender,
}

impl Plan {
    /// Binds `config` to `input`.
    ///
    /// # Errors
    /// A missing field (with a suggestion), an operand of the wrong type, a
    /// constant that doesn't fit, or a name the records already use.
    pub fn new(config: &CalculatorConfig, input: &SchemaRef) -> Result<Self, Diagnostic> {
        let root = KeyPath::root().key("fields");
        let mut known: HashMap<&str, (Source, DataType)> = input
            .fields()
            .iter()
            .enumerate()
            .map(|(i, f)| (f.name().as_str(), (Source::Input(i), f.data_type().clone())))
            .collect();
        let mut steps = Vec::with_capacity(config.fields.len());
        let mut new = Vec::new();
        for (i, c) in config.fields.iter().enumerate() {
            let at = root.clone().index(i);
            if input.field_with_name(&c.name).is_ok() {
                return Err(Diagnostic::error(format!(
                    "The records already have a field \"{}\".",
                    c.name
                ))
                .with_detail("pick another name, or drop the field first with select_values")
                .at_path(at.key("name")));
            }
            let step = step(c, &known, &at)?;
            known.insert(&c.name, (Source::Step(i), step.bound.out().clone()));
            if step.keep {
                new.push(NewField {
                    field: Field::new(&c.name, step.bound.out().clone(), true),
                    at: at.key("name"),
                });
            }
            steps.push(step);
        }
        Ok(Self {
            input: input.clone(),
            steps,
            appender: Appender::new(new),
        })
    }

    /// True when this plan was built for these incoming fields.
    pub fn fits(&self, input: &SchemaRef) -> bool {
        Arc::ptr_eq(&self.input, input) || *self.input == **input
    }

    /// `batch` with the kept fields appended, minus records that divided by
    /// 0, plus one rejection per such record (its first such field).
    ///
    /// # Errors
    /// An overflow or a date out of range, naming the field.
    pub fn apply(
        &mut self,
        batch: &RecordBatch,
    ) -> Result<(RecordBatch, Vec<Rejection>), Diagnostic> {
        let rows = batch.num_rows();
        let mut computed: Vec<ArrayRef> = Vec::with_capacity(self.steps.len());
        let mut bad: Option<BooleanArray> = None;
        let mut rejected = Vec::new();
        for s in &self.steps {
            let col = |src: Source| match src {
                Source::Input(i) => batch.column(i),
                Source::Step(i) => &computed[i],
            };
            let b = s.b.as_ref().map(|b| match b {
                Second::Column(src) => Operand::Column(col(*src)),
                Second::Const(v) => Operand::Const(v),
            });
            let (out, zero) = s.bound.eval(col(s.a), b, rows).map_err(|e| {
                Diagnostic::error(format!("\"{}\" could not be calculated.", s.name))
                    .with_detail(e.to_string())
            })?;
            if let Some(zero) = zero {
                for r in (0..rows).filter(|&r| zero.value(r)) {
                    if !bad.as_ref().is_some_and(|b| b.value(r)) {
                        rejected.push(
                            Rejection::new(
                                r,
                                DIVISION_BY_ZERO,
                                format!("\"{}\" divides by 0.", s.name),
                            )
                            .on_field(&s.name),
                        );
                    }
                }
                bad = Some(match bad {
                    Some(b) => or_kleene(&b, &zero).expect("same length"),
                    None => zero,
                });
            }
            computed.push(out);
        }
        let kept = self
            .steps
            .iter()
            .zip(computed)
            .filter(|(s, _)| s.keep)
            .map(|(_, c)| c);
        let mut out = self.appender.append(batch, kept)?;
        if let Some(bad) = bad {
            rejected.sort_by_key(|r| r.row);
            out = filter_record_batch(&out, &not(&bad).expect("no nulls")).map_err(|e| {
                Diagnostic::error("Records dividing by 0 could not be removed.")
                    .with_detail(e.to_string())
            })?;
        }
        Ok((out, rejected))
    }
}

/// Resolves and binds one calculation at `at` against the fields `known` so far.
fn step(
    c: &Calculation,
    known: &HashMap<&str, (Source, DataType)>,
    at: &KeyPath,
) -> Result<Step, Diagnostic> {
    let find = |name: &str, key: &str| {
        known.get(name).cloned().ok_or_else(|| {
            Diagnostic::error(format!(
                "There is no field \"{name}\" here.{}",
                hint(name, known.keys().copied())
            ))
            .at_path(at.clone().key(key))
        })
    };
    let (a, ta) = find(&c.a, "a")?;
    let (b, tb, constant) = match (&c.b, &c.value) {
        (Some(b), _) => {
            let (src, t) = find(b, "b")?;
            (Some(Second::Column(src)), Some(t), None)
        }
        (None, Some(v)) => {
            let v = value(v).ok_or_else(|| {
                Diagnostic::error("\"value\" must be a number, text or true/false.")
                    .at_path(at.clone().key("value"))
            })?;
            let t = v.data_type().clone();
            (None, Some(t), Some(v))
        }
        (None, None) => (None, None, None),
    };
    let bound = op::bind(c.op, &ta, tb.as_ref(), c.digits.unwrap_or(0)).map_err(|m| {
        let (key, got) = match m.operand {
            0 => ("a", &ta),
            _ if constant.is_some() => ("value", tb.as_ref().expect("binary")),
            _ => ("b", tb.as_ref().expect("binary")),
        };
        Diagnostic::error(format!(
            "\"{}\" needs {} here, but it is {}.",
            if key == "value" {
                "value"
            } else if key == "a" {
                &c.a
            } else {
                c.b.as_deref().unwrap_or("b")
            },
            m.wanted,
            op::describe(got)
        ))
        .at_path(at.clone().key(key))
    })?;
    let b = match constant {
        Some(v) => Some(Second::Const(bound.constant(&v).map_err(|why| {
            Diagnostic::error(format!("\"value\" can't be used: {why}."))
                .at_path(at.clone().key("value"))
        })?)),
        None => b,
    };
    Ok(Step {
        name: c.name.clone(),
        a,
        b,
        bound,
        keep: !c.remove,
    })
}

/// A JSON constant as a one-value column: whole numbers become integers.
fn value(v: &serde_json::Value) -> Option<ArrayRef> {
    use serde_json::Value as J;
    Some(match v {
        J::Number(n) => match n.as_i64() {
            Some(i) => Arc::new(Int64Array::from(vec![i])),
            None => Arc::new(Float64Array::from(vec![n.as_f64()?])),
        },
        J::String(s) => Arc::new(StringArray::from(vec![s.as_str()])),
        J::Bool(b) => Arc::new(BooleanArray::from(vec![*b])),
        _ => return None,
    })
}
