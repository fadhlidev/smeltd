//! `identify_last_record_in_a_stream`: appends a boolean field that is
//! `true` on the last record of the input and `false` on every other one.
//!
//! ```yaml
//! - id: mark_last
//!   type: identify_last_record_in_a_stream
//!   field: is_last
//! ```
//!
//! Records pass on in arrival order. The node holds one batch back until it
//! knows whether another record follows, so memory stays at one batch.
//! An empty input sends nothing.

use std::sync::Arc;

use arrow_array::{ArrayRef, BooleanArray, RecordBatch};
use arrow_schema::{DataType, Field};
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath, ValueType};

use super::append::{Appender, NewField};
use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};
use crate::types;

/// Node type marker.
pub struct IdentifyLastRecordInAStream;

/// Config of [`IdentifyLastRecordInAStream`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct IdentifyLastRecordConfig {
    /// Name of the new boolean field, `true` only on the last record.
    pub field: String,
}

impl NodeSpec for IdentifyLastRecordInAStream {
    const TYPE: &'static str = "identify_last_record_in_a_stream";
    const CATEGORY: Category = Category::Flow;
    const ICON: &'static str = "flag";
    type Config = IdentifyLastRecordConfig;
    const DESCRIPTION: &'static str = "Appends a boolean field that is true on the last record of the input and false on every other one. Records keep their order.";
    const EXAMPLE: &'static str = r#"- id: mark_last
  type: identify_last_record_in_a_stream
  field: is_last
"#;
    // Copies would each see a share: every copy would mark its own "last".
    const SINGLE_COPY: bool = true;

    /// Checks the field name.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        let at = KeyPath::root().key("field");
        if config.field.trim().is_empty() {
            return Err(Diagnostic::error("The flag field needs a name.").at_path(at));
        }
        let meta = types::field(&config.field, ValueType::Boolean, None);
        let field = Field::new(&config.field, DataType::Boolean, false)
            .with_metadata(meta.metadata().clone());
        Ok(Box::new(Marker(Appender::new(vec![NewField {
            field,
            at,
        }]))))
    }
}

/// Runnable [`IdentifyLastRecordInAStream`]: appends the flag field.
struct Marker(Appender);

impl Marker {
    /// `batch` with the flag appended, `true` on its last record only when
    /// `last` says the batch ends the input.
    ///
    /// # Errors
    /// The flag name clashes with an incoming field.
    fn mark(&mut self, batch: &RecordBatch, last: bool) -> Result<RecordBatch, Diagnostic> {
        let rows = batch.num_rows();
        let flags: ArrayRef = Arc::new(BooleanArray::from_iter(
            (0..rows).map(|i| Some(last && i + 1 == rows)),
        ));
        self.0.append(batch, [flags])
    }
}

impl Node for Marker {
    /// Holds one non-empty batch back; sends it unmarked once another
    /// record arrives, or with its last record marked when the input ends.
    fn run(mut self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let mut held: Option<RecordBatch> = None;
            while let Some(b) = io.input.recv().await {
                if b.num_rows() == 0 {
                    continue;
                }
                if let Some(prev) = held.replace(b) {
                    let out = self.mark(&prev, false)?;
                    io.output.send(out).await;
                }
            }
            if let Some(last) = held {
                let out = self.mark(&last, true)?;
                io.output.send(out).await;
            }
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use arrow_array::cast::AsArray;
    use arrow_array::types::Int64Type;
    use arrow_array::{Array, Int64Array};
    use serde_json::json;

    use super::*;
    use crate::nodes::testing::{collect, config};
    use crate::pipeline::run_detached;

    /// `n` records with `id` from `first`.
    fn ids(first: i64, n: i64) -> RecordBatch {
        let c: ArrayRef = Arc::new(Int64Array::from_iter_values(first..first + n));
        RecordBatch::try_from_iter([("id", c)]).expect("batch")
    }

    /// Builds the node with flag field `name`.
    fn node(name: &str) -> Box<dyn Node> {
        IdentifyLastRecordInAStream::build(config(json!({ "field": name }))).expect("build")
    }

    /// Flag values across `batches`, in order.
    fn flags(batches: &[RecordBatch]) -> Vec<bool> {
        batches
            .iter()
            .flat_map(|b| {
                let c = b.column_by_name("last").expect("flag field");
                assert_eq!(c.null_count(), 0);
                c.as_boolean()
                    .iter()
                    .map(|v| v.expect("set"))
                    .collect::<Vec<_>>()
            })
            .collect()
    }

    /// Only the very last record is marked, across batches and past
    /// trailing empty batches; records keep their order.
    #[tokio::test]
    async fn marks_only_the_last() {
        let input = vec![ids(0, 2), ids(2, 0), ids(2, 3), ids(5, 0)];
        let out = collect(node("last"), input).await.expect("run");
        assert_eq!(out.len(), 2);
        assert_eq!(flags(&out), [false, false, false, false, true]);
        let ids: Vec<i64> = out
            .iter()
            .flat_map(|b| b.column(0).as_primitive::<Int64Type>().values().to_vec())
            .collect();
        assert_eq!(ids, [0, 1, 2, 3, 4]);
        let field = out[0].schema().field(1).clone();
        assert_eq!(field.name(), "last");
        assert_eq!(field.data_type(), &DataType::Boolean);
    }

    /// A single record is the last one.
    #[tokio::test]
    async fn single_record() {
        let out = collect(node("last"), vec![ids(7, 1)]).await.expect("run");
        assert_eq!(flags(&out), [true]);
    }

    /// No records in, nothing out, also with only empty batches.
    #[tokio::test]
    async fn empty_input() {
        let d = run_detached(node("last"), Some(Vec::new()), &[]).await;
        assert!(d.expect("run").batches.is_empty());
        let d = run_detached(node("last"), Some(vec![ids(0, 0)]), &[]).await;
        assert!(d.expect("run").batches.is_empty());
    }

    /// A flag named like an incoming field fails the run at `field`.
    #[tokio::test]
    async fn clash_fails() {
        let e = run_detached(node("id"), Some(vec![ids(0, 2)]), &[])
            .await
            .expect_err("clash");
        assert_eq!(e.summary, "The records already have a field \"id\".");
    }

    /// Config: a blank name and unknown keys are refused.
    #[test]
    fn config_checks() {
        let blank = IdentifyLastRecordInAStream::build(config(json!({ "field": " " }))).err();
        let blank = blank.expect("refused");
        assert_eq!(blank.summary, "The flag field needs a name.");
        assert_eq!(
            blank.location.path.map(|p| p.to_string()).as_deref(),
            Some("field")
        );
        let unknown = json!({ "field": "a", "x": 1 });
        assert!(serde_json::from_value::<IdentifyLastRecordConfig>(unknown).is_err());
        assert!(serde_json::from_value::<IdentifyLastRecordConfig>(json!({})).is_err());
    }
}
