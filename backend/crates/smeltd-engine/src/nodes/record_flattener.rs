//! `record_flattener`: flattens consecutive records of a single source column
//! into multiple target columns on one record.
//!
//! ```yaml
//! - id: flatten_kv
//!   type: record_flattener
//!   source_field: val
//!   target_fields: [col1, col2, col3]
//! ```

use std::sync::Arc;

use arrow_array::builder::StringBuilder;
use arrow_array::{ArrayRef, RecordBatch};
use arrow_cast::display::array_value_to_string;
use arrow_schema::{DataType, Field, Schema};
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use crate::pipeline::{BATCH_ROWS, Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};

/// Node type marker.
pub struct RecordFlattener;

/// Config of [`RecordFlattener`].
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct RecordFlattenerConfig {
    /// Input column whose consecutive values are flattened across columns.
    pub source_field: String,
    /// Target column names (determines how many consecutive input rows form one output row).
    pub target_fields: Vec<String>,
}

impl NodeSpec for RecordFlattener {
    const TYPE: &'static str = "record_flattener";
    const CATEGORY: Category = Category::Transform;
    const ICON: &'static str = "rows-3";
    type Config = RecordFlattenerConfig;
    const DESCRIPTION: &'static str = "Flattens N consecutive values of a source field into N target columns on a single output record.";
    const EXAMPLE: &'static str = r#"- id: flatten_kv
  type: record_flattener
  source_field: val
  target_fields: [col1, col2, col3]
"#;

    /// Validates non-blank `source_field` and non-empty `target_fields`.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        if config.source_field.trim().is_empty() {
            return Err(Diagnostic::error("`source_field` must not be blank.")
                .at_path(KeyPath::root().key("source_field")));
        }
        if config.target_fields.is_empty() {
            return Err(Diagnostic::error(
                "`target_fields` must contain at least one target column.",
            )
            .at_path(KeyPath::root().key("target_fields")));
        }
        Ok(Box::new(Runner { config }))
    }
}

/// Runnable `record_flattener` node.
struct Runner {
    /// Validated config.
    config: RecordFlattenerConfig,
}

impl Node for Runner {
    /// Groups consecutive values of `source_field` into rows of `target_fields.len()`.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let width = self.config.target_fields.len();
            let mut values: Vec<Option<String>> = Vec::new();

            while let Some(batch) = io.input.recv().await {
                if io.env.cancel.is_cancelled() {
                    return Ok(());
                }
                let idx = batch
                    .schema()
                    .index_of(&self.config.source_field)
                    .map_err(|_| {
                        Diagnostic::error(format!(
                            "Column \"{}\" not found in input.",
                            self.config.source_field
                        ))
                    })?;
                let col = batch.column(idx);
                for row in 0..batch.num_rows() {
                    if col.is_null(row) {
                        values.push(None);
                    } else {
                        values.push(Some(array_value_to_string(col, row).unwrap_or_default()));
                    }
                }
            }

            if values.is_empty() {
                return Ok(());
            }

            let schema = Arc::new(Schema::new(
                self.config
                    .target_fields
                    .iter()
                    .map(|n| Field::new(n, DataType::Utf8, true))
                    .collect::<Vec<_>>(),
            ));

            let grouped: Vec<&[Option<String>]> = values.chunks(width).collect();
            for batch_rows in grouped.chunks(BATCH_ROWS) {
                if io.env.cancel.is_cancelled() {
                    break;
                }
                let mut builders: Vec<StringBuilder> =
                    (0..width).map(|_| StringBuilder::new()).collect();
                for row in batch_rows {
                    for (col_i, builder) in builders.iter_mut().enumerate() {
                        let cell = row.get(col_i).and_then(|o| o.as_deref());
                        builder.append_option(cell);
                    }
                }
                let cols: Vec<ArrayRef> = builders
                    .into_iter()
                    .map(|mut b| Arc::new(b.finish()) as ArrayRef)
                    .collect();
                let batch = RecordBatch::try_new(Arc::clone(&schema), cols).map_err(|e| {
                    Diagnostic::error("Failed to build flattened batch.").with_detail(e.to_string())
                })?;
                if !io.output.send(batch).await {
                    break;
                }
            }
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use arrow_array::{Array, StringArray};
    use serde_json::json;

    use super::*;
    use crate::nodes::testing::{collect, config};

    #[tokio::test]
    async fn flattens_consecutive_rows_into_target_columns() {
        let schema = Arc::new(Schema::new(vec![Field::new("val", DataType::Utf8, false)]));
        let batch = RecordBatch::try_new(
            schema,
            vec![Arc::new(StringArray::from(vec!["a", "b", "c", "d", "e"]))],
        )
        .expect("batch");

        let cfg: RecordFlattenerConfig = config(json!({
            "source_field": "val",
            "target_fields": ["c1", "c2", "c3"]
        }));
        let out = collect(RecordFlattener::build(cfg).expect("build"), vec![batch])
            .await
            .expect("run");
        assert_eq!(out[0].num_rows(), 2);
        let c1 = out[0]
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("str");
        let c3 = out[0]
            .column(2)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("str");
        assert_eq!(c1.value(0), "a");
        assert_eq!(c3.value(0), "c");
        assert_eq!(c1.value(1), "d");
        assert!(c3.is_null(1));
    }
}
