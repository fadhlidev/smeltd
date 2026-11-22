//! `add_sequence`: appends a counter field, numbering records in the order
//! they arrive.
//!
//! ```yaml
//! - id: number
//!   type: add_sequence
//!   field: line_no
//!   start: 1      # default 1
//!   step: 1       # default 1, may be negative, never 0
//!   end: 9999     # optional: after passing it, counting starts again at `start`
//! ```
//!
//! Runs as one copy so numbers follow the record order. Counting past the
//! integer range without `end` fails instead of wrapping silently.

use arrow_array::{ArrayRef, Int64Array, RecordBatch};
use arrow_schema::{DataType, Field};
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath, ValueType};
use std::sync::Arc;

use super::append::{Appender, NewField};
use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};
use crate::types;

/// Node type marker.
pub struct AddSequence;

/// Config of [`AddSequence`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct AddSequenceConfig {
    /// Name of the new integer field.
    pub field: String,
    /// First value.
    #[serde(default = "one")]
    pub start: i64,
    /// Added for each next record. Negative counts down.
    #[serde(default = "one")]
    pub step: i64,
    /// Last value before counting starts again at `start`. Leave out to
    /// never restart.
    #[serde(default)]
    pub end: Option<i64>,
}

/// Default of `start` and `step`.
fn one() -> i64 {
    1
}

impl NodeSpec for AddSequence {
    const TYPE: &'static str = "add_sequence";
    const CATEGORY: Category = Category::Transform;
    const ICON: &'static str = "list-plus";
    type Config = AddSequenceConfig;
    const DESCRIPTION: &'static str =
        "Appends a counter field, numbering records in the order they arrive.";
    const EXAMPLE: &'static str = r#"- id: number
  type: add_sequence
  field: line_no
  start: 1      # default 1
  step: 1       # default 1, may be negative, never 0
  end: 9999     # optional: after passing it, counting starts again at `start`
"#;
    // Copies would each count from `start` and repeat numbers.
    const SINGLE_COPY: bool = true;

    /// Checks the name, a non-zero step and an `end` reachable from `start`.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        let root = KeyPath::root();
        if config.field.trim().is_empty() {
            return Err(
                Diagnostic::error("The sequence field needs a name.").at_path(root.key("field"))
            );
        }
        if config.step == 0 {
            return Err(Diagnostic::error(
                "\"step\" can't be 0: every record would get the same number.",
            )
            .at_path(root.key("step")));
        }
        if let Some(end) = config.end {
            let ok = if config.step > 0 {
                end >= config.start
            } else {
                end <= config.start
            };
            if !ok {
                let way = if config.step > 0 {
                    "at least"
                } else {
                    "at most"
                };
                return Err(Diagnostic::error(format!(
                    "\"end\" must be {way} \"start\" ({}) when counting with step {}.",
                    config.start, config.step
                ))
                .at_path(root.key("end")));
            }
        }
        let meta = types::field(&config.field, ValueType::Integer, None);
        let field = Field::new(&config.field, DataType::Int64, false)
            .with_metadata(meta.metadata().clone());
        Ok(Box::new(Counter {
            next: Some(config.start),
            start: config.start,
            step: config.step,
            end: config.end,
            appender: Appender::new(vec![NewField {
                field,
                at: root.key("field"),
            }]),
        }))
    }
}

/// Runnable [`AddSequence`].
struct Counter {
    /// Next number to hand out; `None` once the integer range is used up.
    next: Option<i64>,
    /// First value, also where counting restarts.
    start: i64,
    /// Increment.
    step: i64,
    /// Restart point, if any.
    end: Option<i64>,
    /// Appends the counter field.
    appender: Appender,
}

impl Counter {
    /// `rows` next numbers.
    ///
    /// # Errors
    /// Counting past the integer range with no `end`.
    fn numbers(&mut self, rows: usize) -> Result<ArrayRef, Diagnostic> {
        let mut values = Vec::with_capacity(rows);
        for _ in 0..rows {
            let n = self.next.ok_or_else(|| {
                Diagnostic::error("The sequence ran past the largest whole number.")
                    .with_detail("set \"end\" so counting starts again, or use a smaller step")
            })?;
            values.push(n);
            self.next = match (n.checked_add(self.step), self.end) {
                (Some(m), Some(end))
                    if (self.step > 0 && m > end) || (self.step < 0 && m < end) =>
                {
                    Some(self.start)
                }
                // Past the range with an `end`: `end` is in range, so restart.
                (None, Some(_)) => Some(self.start),
                (m, _) => m,
            };
        }
        Ok(Arc::new(Int64Array::from(values)))
    }

    /// `batch` with its numbers appended.
    fn add(&mut self, batch: &RecordBatch) -> Result<RecordBatch, Diagnostic> {
        let numbers = self.numbers(batch.num_rows())?;
        self.appender.append(batch, [numbers])
    }
}

impl Node for Counter {
    /// Numbers every record in arrival order.
    fn run(mut self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            while let Some(batch) = io.input.recv().await {
                let out = self.add(&batch)?;
                if !io.output.send(out).await {
                    break;
                }
            }
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use arrow_array::cast::AsArray;
    use arrow_array::types::Int64Type;
    use serde_json::json;

    use super::*;
    use crate::nodes::testing::{collect, config};

    /// Builds from JSON.
    fn build(v: serde_json::Value) -> Result<Box<dyn Node>, Diagnostic> {
        AddSequence::build(config(v))
    }

    /// Batch with `rows` records of field `a`.
    fn batch(rows: usize) -> RecordBatch {
        let a: ArrayRef = Arc::new(Int64Array::from(vec![0; rows]));
        RecordBatch::try_from_iter([("a", a)]).expect("batch")
    }

    /// The sequence values of all output batches.
    async fn numbers(v: serde_json::Value, sizes: &[usize]) -> Result<Vec<i64>, Diagnostic> {
        let out = collect(
            build(v).expect("build"),
            sizes.iter().map(|&n| batch(n)).collect(),
        )
        .await?;
        Ok(out
            .iter()
            .flat_map(|b| b.column(1).as_primitive::<Int64Type>().values().to_vec())
            .collect())
    }

    /// Counts across batches from 1 by default.
    #[tokio::test]
    async fn counts_across_batches() {
        let got = numbers(json!({ "field": "n" }), &[2, 0, 3])
            .await
            .expect("runs");
        assert_eq!(got, [1, 2, 3, 4, 5]);
    }

    /// Custom start and negative step.
    #[tokio::test]
    async fn counts_down() {
        let got = numbers(json!({ "field": "n", "start": 10, "step": -3 }), &[4])
            .await
            .expect("runs");
        assert_eq!(got, [10, 7, 4, 1]);
    }

    /// Restarts after passing `end`, both ways.
    #[tokio::test]
    async fn restarts_after_end() {
        let up = numbers(
            json!({ "field": "n", "start": 1, "step": 2, "end": 5 }),
            &[5],
        )
        .await
        .expect("runs");
        assert_eq!(up, [1, 3, 5, 1, 3]);
        let down = numbers(
            json!({ "field": "n", "start": 3, "step": -1, "end": 2 }),
            &[5],
        )
        .await
        .expect("runs");
        assert_eq!(down, [3, 2, 3, 2, 3]);
    }

    /// Running out of integers fails without `end`, restarts with it.
    #[tokio::test]
    async fn integer_range_edge() {
        let d = numbers(json!({ "field": "n", "start": i64::MAX - 1 }), &[3])
            .await
            .expect_err("overflow");
        assert_eq!(d.summary, "The sequence ran past the largest whole number.");
        let got = numbers(
            json!({ "field": "n", "start": i64::MAX - 1, "end": i64::MAX }),
            &[3],
        )
        .await
        .expect("runs");
        assert_eq!(got, [i64::MAX - 1, i64::MAX, i64::MAX - 1]);
    }

    /// The field is a non-null integer named as configured.
    #[tokio::test]
    async fn field_shape() {
        let out = collect(
            build(json!({ "field": "n" })).expect("build"),
            vec![batch(1)],
        )
        .await
        .expect("runs");
        let f = out[0].schema().field(1).clone();
        assert_eq!(f.name(), "n");
        assert_eq!(f.data_type(), &DataType::Int64);
        assert!(!f.is_nullable());
        assert_eq!(types::value_type(&f), Some(ValueType::Integer));
    }

    /// Config problems with their paths.
    #[test]
    fn config_errors() {
        let cases = [
            (json!({ "field": " " }), "field"),
            (json!({ "field": "n", "step": 0 }), "step"),
            (json!({ "field": "n", "start": 5, "end": 4 }), "end"),
            (
                json!({ "field": "n", "start": 5, "step": -1, "end": 6 }),
                "end",
            ),
        ];
        for (c, path) in cases {
            let d = build(c.clone()).err().expect("fails");
            assert_eq!(
                d.location.path.map(|p| p.to_string()).as_deref(),
                Some(path),
                "{c}"
            );
        }
        assert!(build(json!({ "field": "n", "start": 5, "end": 5 })).is_ok());
    }
}
