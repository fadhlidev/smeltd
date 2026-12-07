//! `add_value_fields_changing_sequence`: appends a sequence counter column that
//! resets to `start` whenever the value of any watched key field changes.
//!
//! ```yaml
//! - id: group_seq
//!   type: add_value_fields_changing_sequence
//!   result_field: seq
//!   fields: [customer_id]
//!   start: 1
//!   increment: 1
//! ```

use std::sync::Arc;

use arrow_array::builder::Int64Builder;
use arrow_array::{ArrayRef, RecordBatch};
use arrow_cast::display::array_value_to_string;
use arrow_schema::{DataType, Field, Schema};
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};

/// Node type marker.
pub struct AddValueFieldsChangingSequence;

/// Config of [`AddValueFieldsChangingSequence`].
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct AddValueFieldsChangingSequenceConfig {
    /// Output column name for the sequence number (default `"result"`).
    #[serde(default = "default_result_field")]
    pub result_field: String,
    /// Watched key columns whose change resets the sequence to `start`.
    pub fields: Vec<String>,
    /// Starting sequence number after each reset (default `1`).
    #[serde(default = "default_start")]
    pub start: i64,
    /// Increment added on each consecutive matching row (default `1`).
    #[serde(default = "default_increment")]
    pub increment: i64,
}

/// Default `result_field`.
fn default_result_field() -> String {
    "result".to_string()
}

/// Default `start: 1`.
fn default_start() -> i64 {
    1
}

/// Default `increment: 1`.
fn default_increment() -> i64 {
    1
}

impl NodeSpec for AddValueFieldsChangingSequence {
    const TYPE: &'static str = "add_value_fields_changing_sequence";
    const CATEGORY: Category = Category::Transform;
    const ICON: &'static str = "list-ordered";
    type Config = AddValueFieldsChangingSequenceConfig;
    const DESCRIPTION: &'static str = "Adds a sequence counter that resets to `start` whenever any watched key field changes value.";
    const EXAMPLE: &'static str = r#"- id: group_seq
  type: add_value_fields_changing_sequence
  result_field: seq
  fields: [customer_id]
  start: 1
  increment: 1
"#;

    /// Validates non-blank `result_field` and non-empty `fields`.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        if config.result_field.trim().is_empty() {
            return Err(Diagnostic::error("`result_field` must not be blank.")
                .at_path(KeyPath::root().key("result_field")));
        }
        if config.fields.is_empty() {
            return Err(
                Diagnostic::error("`fields` must contain at least one key field.")
                    .at_path(KeyPath::root().key("fields")),
            );
        }
        Ok(Box::new(Runner { config }))
    }
}

/// Runnable `add_value_fields_changing_sequence` node.
struct Runner {
    /// Validated config.
    config: AddValueFieldsChangingSequenceConfig,
}

impl Node for Runner {
    /// Appends the resetting sequence column across all incoming batches.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let mut prev_key: Option<Vec<Option<String>>> = None;
            let mut current = self.config.start;

            while let Some(batch) = io.input.recv().await {
                if io.env.cancel.is_cancelled() {
                    break;
                }
                let schema = batch.schema();
                let key_indices: Vec<usize> = self
                    .config
                    .fields
                    .iter()
                    .map(|name| {
                        schema.index_of(name).map_err(|_| {
                            Diagnostic::error(format!("Key column \"{name}\" not found in input."))
                        })
                    })
                    .collect::<Result<_, _>>()?;

                let mut seq_b = Int64Builder::with_capacity(batch.num_rows());
                for row in 0..batch.num_rows() {
                    let key: Vec<Option<String>> = key_indices
                        .iter()
                        .map(|&idx| {
                            let col = batch.column(idx);
                            if col.is_null(row) {
                                None
                            } else {
                                Some(array_value_to_string(col, row).unwrap_or_default())
                            }
                        })
                        .collect();

                    if prev_key.as_ref() == Some(&key) {
                        current += self.config.increment;
                    } else {
                        current = self.config.start;
                        prev_key = Some(key);
                    }
                    seq_b.append_value(current);
                }

                let mut fields: Vec<Arc<Field>> = schema.fields().iter().cloned().collect();
                fields.push(Arc::new(Field::new(
                    &self.config.result_field,
                    DataType::Int64,
                    false,
                )));
                let mut cols = batch.columns().to_vec();
                cols.push(Arc::new(seq_b.finish()) as ArrayRef);
                let out =
                    RecordBatch::try_new(Arc::new(Schema::new(fields)), cols).map_err(|e| {
                        Diagnostic::error("Failed to append sequence column.")
                            .with_detail(e.to_string())
                    })?;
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
    use arrow_array::{Int64Array, StringArray};
    use serde_json::json;

    use super::*;
    use crate::nodes::testing::{collect, config};

    #[tokio::test]
    async fn resets_sequence_when_key_changes() {
        let schema = Arc::new(Schema::new(vec![Field::new("grp", DataType::Utf8, false)]));
        let batch = RecordBatch::try_new(
            schema,
            vec![Arc::new(StringArray::from(vec![
                "A", "A", "B", "B", "B", "A",
            ]))],
        )
        .expect("batch");

        let cfg: AddValueFieldsChangingSequenceConfig = config(json!({
            "result_field": "seq",
            "fields": ["grp"],
            "start": 10,
            "increment": 5
        }));
        let out = collect(
            AddValueFieldsChangingSequence::build(cfg).expect("build"),
            vec![batch],
        )
        .await
        .expect("run");
        let seq = out[0]
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("i64");
        assert_eq!(seq.values(), &[10, 15, 10, 15, 20, 10]);
    }
}
