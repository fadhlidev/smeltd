//! `set_field_value`: replaces the value of one or more target columns with
//! the value of another column in the same record.
//!
//! ```yaml
//! - id: copy_field
//!   type: set_field_value
//!   fields:
//!     - { target: billing_email, source: primary_email }
//! ```

use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::Schema;
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};

/// Node type marker.
pub struct SetFieldValue;

/// One field replacement rule.
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct FieldCopySpec {
    /// Existing column whose values will be replaced.
    pub target: String,
    /// Existing column whose values will be copied into `target`.
    pub source: String,
}

/// Config of [`SetFieldValue`].
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SetFieldValueConfig {
    /// Target-from-source replacement rules.
    pub fields: Vec<FieldCopySpec>,
}

impl NodeSpec for SetFieldValue {
    const TYPE: &'static str = "set_field_value";
    const CATEGORY: Category = Category::Transform;
    const ICON: &'static str = "replace";
    type Config = SetFieldValueConfig;
    const DESCRIPTION: &'static str = "Replaces the values of one or more target fields with values copied from another field in the stream.";
    const EXAMPLE: &'static str = r#"- id: copy_field
  type: set_field_value
  fields:
    - { target: billing_email, source: primary_email }
"#;

    /// Validates non-empty `fields`.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        if config.fields.is_empty() {
            return Err(
                Diagnostic::error("`fields` must contain at least one replacement rule.")
                    .at_path(KeyPath::root().key("fields")),
            );
        }
        Ok(Box::new(Runner { config }))
    }
}

/// Runnable `set_field_value` node.
struct Runner {
    /// Validated config.
    config: SetFieldValueConfig,
}

impl Node for Runner {
    /// Replaces target columns in every incoming batch with cloned source arrays.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            while let Some(batch) = io.input.recv().await {
                if io.env.cancel.is_cancelled() {
                    break;
                }
                let schema = batch.schema();
                let mut fields: Vec<_> = schema.fields().iter().cloned().collect();
                let mut cols = batch.columns().to_vec();

                for rule in &self.config.fields {
                    let t_idx = schema.index_of(&rule.target).map_err(|_| {
                        Diagnostic::error(format!("Target column \"{}\" not found.", rule.target))
                    })?;
                    let s_idx = schema.index_of(&rule.source).map_err(|_| {
                        Diagnostic::error(format!("Source column \"{}\" not found.", rule.source))
                    })?;
                    let src_field = schema.field(s_idx);
                    fields[t_idx] =
                        Arc::new(src_field.as_ref().clone().with_name(rule.target.clone()));
                    cols[t_idx] = Arc::clone(&cols[s_idx]);
                }

                let out =
                    RecordBatch::try_new(Arc::new(Schema::new(fields)), cols).map_err(|e| {
                        Diagnostic::error("Failed to replace field values.")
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
    use arrow_array::StringArray;
    use arrow_schema::{DataType, Field};
    use serde_json::json;

    use super::*;
    use crate::nodes::testing::{collect, config};

    #[tokio::test]
    async fn replaces_target_column_with_source_column() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("primary", DataType::Utf8, false),
            Field::new("backup", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["a@x.com", "b@x.com"])),
                Arc::new(StringArray::from(vec!["old1", "old2"])),
            ],
        )
        .expect("batch");

        let cfg: SetFieldValueConfig = config(json!({
            "fields": [{ "target": "backup", "source": "primary" }]
        }));
        let out = collect(SetFieldValue::build(cfg).expect("build"), vec![batch])
            .await
            .expect("run");
        let backup = out[0]
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("str");
        assert_eq!(backup.value(0), "a@x.com");
        assert_eq!(backup.value(1), "b@x.com");
    }
}
