//! `set_field_value_to_a_constant`: replaces the value of one or more existing
//! columns with a constant (supporting `${VAR}` substitution and null).
//!
//! ```yaml
//! - id: mask_env
//!   type: set_field_value_to_a_constant
//!   fields:
//!     - { name: status, value: archived }
//! ```

use std::sync::Arc;

use arrow_array::builder::StringBuilder;
use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};

/// Node type marker.
pub struct SetFieldValueToAConstant;

/// One constant replacement rule.
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ConstantReplaceSpec {
    /// Existing column name to overwrite.
    pub name: String,
    /// Replacement string value (omit or `null` to set every row to null).
    #[serde(default)]
    pub value: Option<String>,
    /// Expand `${VAR}` references in `value` (default `true`).
    #[serde(default = "default_expand_vars")]
    pub expand_vars: bool,
}

/// Default `expand_vars: true`.
fn default_expand_vars() -> bool {
    true
}

/// Config of [`SetFieldValueToAConstant`].
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SetFieldValueToAConstantConfig {
    /// Column replacement rules.
    pub fields: Vec<ConstantReplaceSpec>,
}

impl NodeSpec for SetFieldValueToAConstant {
    const TYPE: &'static str = "set_field_value_to_a_constant";
    const CATEGORY: Category = Category::Transform;
    const ICON: &'static str = "equal";
    type Config = SetFieldValueToAConstantConfig;
    const DESCRIPTION: &'static str =
        "Replaces the values of one or more existing fields with a constant value (or null).";
    const EXAMPLE: &'static str = r#"- id: mask_env
  type: set_field_value_to_a_constant
  fields:
    - { name: status, value: archived }
"#;

    /// Validates non-empty `fields`.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        if config.fields.is_empty() {
            return Err(
                Diagnostic::error("`fields` must contain at least one field to update.")
                    .at_path(KeyPath::root().key("fields")),
            );
        }
        Ok(Box::new(Runner { config }))
    }
}

/// Runnable `set_field_value_to_a_constant` node.
struct Runner {
    /// Validated config.
    config: SetFieldValueToAConstantConfig,
}

/// Expands `${NAME}` tokens using runtime variables from `vars`.
fn expand_runtime_vars(vars: &crate::vars::RunVars, input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut rest = input;
    while let Some(start) = rest.find("${") {
        out.push_str(&rest[..start]);
        let after = &rest[start + 2..];
        if let Some(end) = after.find('}') {
            let name = &after[..end];
            if let Some(val) = vars.get(name) {
                out.push_str(&val.to_string());
            } else {
                out.push_str(&rest[start..start + 2 + end + 1]);
            }
            rest = &after[end + 1..];
        } else {
            out.push_str(&rest[start..]);
            return out;
        }
    }
    out.push_str(rest);
    out
}

impl Node for Runner {
    /// Overwrites configured columns with the constant string/null in every batch.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let mut resolved_vals = Vec::with_capacity(self.config.fields.len());
            for f in &self.config.fields {
                let val = match &f.value {
                    Some(v) if f.expand_vars => Some(expand_runtime_vars(&io.vars, v)),
                    Some(v) => Some(v.clone()),
                    None => None,
                };
                resolved_vals.push((f.name.clone(), val));
            }

            while let Some(batch) = io.input.recv().await {
                if io.env.cancel.is_cancelled() {
                    break;
                }
                let schema = batch.schema();
                let mut fields: Vec<Arc<Field>> = schema.fields().iter().cloned().collect();
                let mut cols = batch.columns().to_vec();
                let rows = batch.num_rows();

                for (name, val) in &resolved_vals {
                    let idx = schema.index_of(name).map_err(|_| {
                        Diagnostic::error(format!("Column \"{name}\" not found in input."))
                    })?;
                    let mut b = StringBuilder::with_capacity(rows, rows * 8);
                    for _ in 0..rows {
                        b.append_option(val.as_deref());
                    }
                    fields[idx] = Arc::new(Field::new(name, DataType::Utf8, true));
                    cols[idx] = Arc::new(b.finish()) as ArrayRef;
                }

                let out =
                    RecordBatch::try_new(Arc::new(Schema::new(fields)), cols).map_err(|e| {
                        Diagnostic::error("Failed to set constant field values.")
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
    use arrow_array::{Array, StringArray};
    use serde_json::json;

    use super::*;
    use crate::nodes::testing::{collect, config};

    #[tokio::test]
    async fn overwrites_columns_with_constant_and_null() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("status", DataType::Utf8, true),
            Field::new("secret", DataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["open", "pending"])),
                Arc::new(StringArray::from(vec!["s1", "s2"])),
            ],
        )
        .expect("batch");

        let cfg: SetFieldValueToAConstantConfig = config(json!({
            "fields": [
                { "name": "status", "value": "archived" },
                { "name": "secret", "value": null }
            ]
        }));
        let out = collect(
            SetFieldValueToAConstant::build(cfg).expect("build"),
            vec![batch],
        )
        .await
        .expect("run");
        let status = out[0]
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("str");
        let secret = out[0]
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("str");
        assert_eq!(status.value(0), "archived");
        assert_eq!(status.value(1), "archived");
        assert!(secret.is_null(0));
        assert!(secret.is_null(1));
    }
}
