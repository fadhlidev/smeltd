//! `modify_values_from_a_single_record`: builds a nested JSON document per
//! input record by placing flat fields at dot-separated target paths.

use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch, StringArray};
use arrow_cast::display::array_value_to_string;
use arrow_schema::{DataType, Field, Schema};
use schemars::JsonSchema;
use serde::Deserialize;
use serde_json::{Map, Value};
use smeltd_core::{Diagnostic, KeyPath};

use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};

/// Mapping from a source input field to a dot-separated JSON target path.
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SingleRecordFieldMapping {
    /// Source column name in the input record.
    pub source_field: String,
    /// Dot-separated target JSON path (e.g. `customer.address.city`).
    pub target_path: String,
}

/// Node type marker for `modify_values_from_a_single_record`.
pub struct ModifyValuesFromASingleRecord;

/// Config of [`ModifyValuesFromASingleRecord`].
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ModifyValuesFromASingleRecordConfig {
    /// Output column name receiving the serialized JSON object (default `"json"`).
    #[serde(default = "default_output_field")]
    pub output_field: String,
    /// Field-to-path mappings.
    pub mappings: Vec<SingleRecordFieldMapping>,
    /// Keep original input columns alongside `output_field` (default `true`).
    #[serde(default = "default_true")]
    pub keep_input_fields: bool,
}

/// Default output field `"json"`.
fn default_output_field() -> String {
    "json".to_string()
}

/// Default `true`.
fn default_true() -> bool {
    true
}

/// Inserts `val` into `root` at the dot-separated `path`, creating intermediate objects.
pub(crate) fn insert_dot_path(root: &mut Map<String, Value>, path: &str, val: Value) {
    let parts: Vec<&str> = path.split('.').filter(|s| !s.is_empty()).collect();
    if parts.is_empty() {
        return;
    }
    let mut cur = root;
    for part in &parts[..parts.len() - 1] {
        let key = (*part).to_string();
        if !cur.get(&key).is_some_and(Value::is_object) {
            cur.insert(key.clone(), Value::Object(Map::new()));
        }
        cur = match cur.get_mut(&key) {
            Some(Value::Object(map)) => map,
            _ => unreachable!("inserted object above"),
        };
    }
    if let Some(last) = parts.last() {
        cur.insert((*last).to_string(), val);
    }
}

impl NodeSpec for ModifyValuesFromASingleRecord {
    const TYPE: &'static str = "modify_values_from_a_single_record";
    const CATEGORY: Category = Category::Transform;
    const ICON: &'static str = "braces";
    type Config = ModifyValuesFromASingleRecordConfig;
    const DESCRIPTION: &'static str = "Builds a nested JSON object from flat fields of each individual record using dot-path mappings.";
    const EXAMPLE: &'static str = r#"- id: build_nested
  type: modify_values_from_a_single_record
  output_field: payload
  mappings:
    - source_field: city
      target_path: customer.address.city
"#;

    /// Validates non-blank `output_field` and non-empty `mappings`.
    fn build(c: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        if c.output_field.trim().is_empty() {
            return Err(Diagnostic::error("`output_field` must not be blank.")
                .at_path(KeyPath::root().key("output_field")));
        }
        if c.mappings.is_empty() {
            return Err(Diagnostic::error("`mappings` must not be empty.")
                .at_path(KeyPath::root().key("mappings")));
        }
        Ok(Box::new(SingleRecordRunner(c)))
    }
}

/// Runnable form of [`ModifyValuesFromASingleRecord`].
struct SingleRecordRunner(ModifyValuesFromASingleRecordConfig);

impl Node for SingleRecordRunner {
    /// Builds one nested JSON string per input row and appends `output_field`.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let cfg = self.0;
            while let Some(batch) = io.input.recv().await {
                if io.env.cancel.is_cancelled() {
                    return Ok(());
                }
                let schema = batch.schema();
                let indices: Vec<(usize, &str)> = cfg
                    .mappings
                    .iter()
                    .map(|m| {
                        let idx = schema.index_of(&m.source_field).map_err(|_| {
                            Diagnostic::error(format!(
                                "Source field `{}` not found.",
                                m.source_field
                            ))
                        })?;
                        Ok((idx, m.target_path.as_str()))
                    })
                    .collect::<Result<_, Diagnostic>>()?;

                let mut json_vals = Vec::with_capacity(batch.num_rows());
                for row in 0..batch.num_rows() {
                    let mut root = Map::new();
                    for &(col_idx, path) in &indices {
                        let col = batch.column(col_idx);
                        let val = if col.is_null(row) {
                            Value::Null
                        } else {
                            Value::String(array_value_to_string(col, row).unwrap_or_default())
                        };
                        insert_dot_path(&mut root, path, val);
                    }
                    let s = serde_json::to_string(&Value::Object(root)).unwrap_or_default();
                    json_vals.push(s);
                }

                let mut fields = Vec::new();
                let mut cols: Vec<ArrayRef> = Vec::new();
                if cfg.keep_input_fields {
                    for (i, f) in schema.fields().iter().enumerate() {
                        fields.push(f.as_ref().clone());
                        cols.push(batch.column(i).clone());
                    }
                }
                fields.push(Field::new(&cfg.output_field, DataType::Utf8, false));
                cols.push(Arc::new(StringArray::from(json_vals)) as ArrayRef);

                let out = RecordBatch::try_new(Arc::new(Schema::new(fields)), cols)
                    .map_err(|e| Diagnostic::error(format!("batch build failed: {e}")))?;
                if !io.output.send(out).await {
                    return Ok(());
                }
            }
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{ArrayRef, RecordBatch, StringArray};
    use serde_json::json;

    use super::*;
    use crate::nodes::testing::{collect, config};

    #[tokio::test]
    async fn builds_nested_json_from_single_record() {
        let name: ArrayRef = Arc::new(StringArray::from(vec!["Alice"]));
        let city: ArrayRef = Arc::new(StringArray::from(vec!["Jakarta"]));
        let batch = RecordBatch::try_from_iter([("name", name), ("city", city)]).expect("batch");

        let node = ModifyValuesFromASingleRecord::build(config(json!({
            "output_field": "doc",
            "keep_input_fields": false,
            "mappings": [
                { "source_field": "name", "target_path": "user.name" },
                { "source_field": "city", "target_path": "user.address.city" }
            ]
        })))
        .expect("build");

        let out = collect(node, vec![batch]).await.expect("run");
        assert_eq!(out.len(), 1);
        let col = out[0]
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("str");
        let parsed: Value = serde_json::from_str(col.value(0)).expect("json");
        assert_eq!(parsed["user"]["name"], "Alice");
        assert_eq!(parsed["user"]["address"]["city"], "Jakarta");
    }
}
