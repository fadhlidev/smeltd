//! `metadata_structure_of_stream`: inspects the schema of the incoming stream
//! and emits one metadata record per column (`position`, `field_name`,
//! `data_type`, `nullable`).
//!
//! ```yaml
//! - id: stream_meta
//!   type: metadata_structure_of_stream
//! ```

use std::sync::Arc;

use arrow_array::builder::{BooleanBuilder, Int64Builder, StringBuilder};
use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::Diagnostic;

use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};

/// Node type marker.
pub struct MetadataStructureOfStream;

/// Config of [`MetadataStructureOfStream`].
#[derive(Debug, Clone, Default, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct MetadataStructureOfStreamConfig {
    /// Include 1-based column position field (default `true`).
    #[serde(default = "default_true")]
    pub include_position: bool,
    /// Include field name column (default `true`).
    #[serde(default = "default_true")]
    pub include_field_name: bool,
    /// Include Arrow data type column (default `true`).
    #[serde(default = "default_true")]
    pub include_type: bool,
    /// Include nullable boolean column (default `true`).
    #[serde(default = "default_true")]
    pub include_nullable: bool,
}

/// Default `true`.
fn default_true() -> bool {
    true
}

impl NodeSpec for MetadataStructureOfStream {
    const TYPE: &'static str = "metadata_structure_of_stream";
    const CATEGORY: Category = Category::Utility;
    const ICON: &'static str = "list-tree";
    type Config = MetadataStructureOfStreamConfig;
    const DESCRIPTION: &'static str = "Reads the schema of the incoming stream and emits one metadata record per column (position, name, type, nullable).";
    const EXAMPLE: &'static str = r#"- id: stream_meta
  type: metadata_structure_of_stream
"#;

    /// Builds the metadata inspector node.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        Ok(Box::new(Runner { config }))
    }
}

/// Runnable `metadata_structure_of_stream` node.
struct Runner {
    /// Validated config.
    config: MetadataStructureOfStreamConfig,
}

impl Node for Runner {
    /// Captures the first incoming batch's schema, drains remaining batches,
    /// and emits one row per column.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let mut captured_schema: Option<Arc<Schema>> = None;
            while let Some(batch) = io.input.recv().await {
                if io.env.cancel.is_cancelled() {
                    return Ok(());
                }
                if captured_schema.is_none() {
                    captured_schema = Some(batch.schema());
                }
            }
            let Some(in_schema) = captured_schema else {
                return Ok(());
            };

            let mut out_fields = Vec::new();
            let mut out_cols: Vec<ArrayRef> = Vec::new();

            if self.config.include_position {
                let mut b = Int64Builder::new();
                for i in 0..in_schema.fields().len() {
                    b.append_value((i + 1) as i64);
                }
                out_fields.push(Field::new("position", DataType::Int64, false));
                out_cols.push(Arc::new(b.finish()));
            }
            if self.config.include_field_name {
                let mut b = StringBuilder::new();
                for f in in_schema.fields() {
                    b.append_value(f.name());
                }
                out_fields.push(Field::new("field_name", DataType::Utf8, false));
                out_cols.push(Arc::new(b.finish()));
            }
            if self.config.include_type {
                let mut b = StringBuilder::new();
                for f in in_schema.fields() {
                    b.append_value(format!("{}", f.data_type()));
                }
                out_fields.push(Field::new("data_type", DataType::Utf8, false));
                out_cols.push(Arc::new(b.finish()));
            }
            if self.config.include_nullable {
                let mut b = BooleanBuilder::new();
                for f in in_schema.fields() {
                    b.append_value(f.is_nullable());
                }
                out_fields.push(Field::new("nullable", DataType::Boolean, false));
                out_cols.push(Arc::new(b.finish()));
            }

            if out_fields.is_empty() {
                return Ok(());
            }
            let batch =
                RecordBatch::try_new(Arc::new(Schema::new(out_fields)), out_cols).map_err(|e| {
                    Diagnostic::error("Failed to build stream metadata batch.")
                        .with_detail(e.to_string())
                })?;
            let _ = io.output.send(batch).await;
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
    async fn emits_one_row_per_input_column() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![1])),
                Arc::new(StringArray::from(vec![Some("Alice")])),
            ],
        )
        .expect("batch");

        let cfg: MetadataStructureOfStreamConfig = config(json!({}));
        let out = collect(
            MetadataStructureOfStream::build(cfg).expect("build"),
            vec![batch],
        )
        .await
        .expect("run");
        assert_eq!(out[0].num_rows(), 2);
        let names = out[0]
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("str");
        assert_eq!(names.value(0), "id");
        assert_eq!(names.value(1), "name");
    }
}
