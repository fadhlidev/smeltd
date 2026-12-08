//! `modify_values_from_grouped_records`: groups input records by key fields
//! and builds a nested JSON document containing an array of child objects per group.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch, StringArray};
use arrow_cast::display::array_value_to_string;
use arrow_schema::{DataType, Field, Schema};
use schemars::JsonSchema;
use serde::Deserialize;
use serde_json::{Map, Value};
use smeltd_core::{Diagnostic, KeyPath};

use super::modify_values_from_a_single_record::insert_dot_path;
use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};

/// Mapping of a grouped child column into a dot-path inside each item object.
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct GroupedFieldMapping {
    /// Source column name.
    pub source_field: String,
    /// Target JSON key/dot-path inside each grouped item.
    pub target_path: String,
}

/// Node type marker for `modify_values_from_grouped_records`.
pub struct ModifyValuesFromGroupedRecords;

/// Config of [`ModifyValuesFromGroupedRecords`].
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ModifyValuesFromGroupedRecordsConfig {
    /// Grouping key field names.
    pub group_fields: Vec<String>,
    /// JSON key name for the nested array of grouped items (default `"items"`).
    #[serde(default = "default_items_key")]
    pub items_key: String,
    /// Output column name holding the serialized JSON document (default `"json"`).
    #[serde(default = "default_output_field")]
    pub output_field: String,
    /// Mappings for fields included in each grouped item object.
    pub item_mappings: Vec<GroupedFieldMapping>,
}

/// Default nested items key `"items"`.
fn default_items_key() -> String {
    "items".to_string()
}

/// Default output field `"json"`.
fn default_output_field() -> String {
    "json".to_string()
}

impl NodeSpec for ModifyValuesFromGroupedRecords {
    const TYPE: &'static str = "modify_values_from_grouped_records";
    const CATEGORY: Category = Category::Transform;
    const ICON: &'static str = "list-tree";
    type Config = ModifyValuesFromGroupedRecordsConfig;
    const DESCRIPTION: &'static str = "Groups input records by key fields and produces one hierarchical JSON document with nested item arrays per group.";
    const EXAMPLE: &'static str = r#"- id: group_json
  type: modify_values_from_grouped_records
  group_fields: [order_id]
  items_key: lines
  output_field: order_json
  item_mappings:
    - source_field: sku
      target_path: product.sku
"#;

    /// Validates `group_fields`, `output_field`, and `item_mappings`.
    fn build(c: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        if c.group_fields.is_empty() {
            return Err(Diagnostic::error("`group_fields` must not be empty.")
                .at_path(KeyPath::root().key("group_fields")));
        }
        if c.output_field.trim().is_empty() {
            return Err(Diagnostic::error("`output_field` must not be blank.")
                .at_path(KeyPath::root().key("output_field")));
        }
        if c.item_mappings.is_empty() {
            return Err(Diagnostic::error("`item_mappings` must not be empty.")
                .at_path(KeyPath::root().key("item_mappings")));
        }
        Ok(Box::new(GroupedRunner(c)))
    }
}

/// Runnable form of [`ModifyValuesFromGroupedRecords`].
struct GroupedRunner(ModifyValuesFromGroupedRecordsConfig);

impl Node for GroupedRunner {
    /// Aggregates all input records by `group_fields` and emits one JSON row per group.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let cfg = self.0;
            let mut groups: BTreeMap<Vec<String>, Vec<Value>> = BTreeMap::new();

            while let Some(batch) = io.input.recv().await {
                if io.env.cancel.is_cancelled() {
                    return Ok(());
                }
                let schema = batch.schema();
                let group_indices: Vec<usize> = cfg
                    .group_fields
                    .iter()
                    .map(|g| {
                        schema
                            .index_of(g)
                            .map_err(|_| Diagnostic::error(format!("Group field `{g}` not found.")))
                    })
                    .collect::<Result<_, _>>()?;
                let item_indices: Vec<(usize, &str)> = cfg
                    .item_mappings
                    .iter()
                    .map(|m| {
                        let idx = schema.index_of(&m.source_field).map_err(|_| {
                            Diagnostic::error(format!(
                                "Item source field `{}` not found.",
                                m.source_field
                            ))
                        })?;
                        Ok((idx, m.target_path.as_str()))
                    })
                    .collect::<Result<_, Diagnostic>>()?;

                for row in 0..batch.num_rows() {
                    let key: Vec<String> = group_indices
                        .iter()
                        .map(|&idx| {
                            let col = batch.column(idx);
                            if col.is_null(row) {
                                String::new()
                            } else {
                                array_value_to_string(col, row).unwrap_or_default()
                            }
                        })
                        .collect();
                    let mut item_obj = Map::new();
                    for &(col_idx, path) in &item_indices {
                        let col = batch.column(col_idx);
                        let val = if col.is_null(row) {
                            Value::Null
                        } else {
                            Value::String(array_value_to_string(col, row).unwrap_or_default())
                        };
                        insert_dot_path(&mut item_obj, path, val);
                    }
                    groups.entry(key).or_default().push(Value::Object(item_obj));
                }
            }

            if groups.is_empty() {
                return Ok(());
            }

            let mut key_cols: Vec<Vec<String>> = vec![Vec::new(); cfg.group_fields.len()];
            let mut json_col: Vec<String> = Vec::with_capacity(groups.len());

            for (key, items) in groups {
                let mut doc = Map::new();
                for (i, g_name) in cfg.group_fields.iter().enumerate() {
                    key_cols[i].push(key[i].clone());
                    doc.insert(g_name.clone(), Value::String(key[i].clone()));
                }
                doc.insert(cfg.items_key.clone(), Value::Array(items));
                json_col.push(serde_json::to_string(&Value::Object(doc)).unwrap_or_default());
            }

            let mut fields: Vec<Field> = cfg
                .group_fields
                .iter()
                .map(|g| Field::new(g, DataType::Utf8, false))
                .collect();
            fields.push(Field::new(&cfg.output_field, DataType::Utf8, false));

            let mut arrays: Vec<ArrayRef> = key_cols
                .into_iter()
                .map(|v| Arc::new(StringArray::from(v)) as ArrayRef)
                .collect();
            arrays.push(Arc::new(StringArray::from(json_col)) as ArrayRef);

            let out = RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays)
                .map_err(|e| Diagnostic::error(format!("grouped JSON batch failed: {e}")))?;
            let _ = io.output.send(out).await;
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
    async fn groups_rows_into_nested_json_arrays() {
        let oid: ArrayRef = Arc::new(StringArray::from(vec!["O1", "O1", "O2"]));
        let sku: ArrayRef = Arc::new(StringArray::from(vec!["A", "B", "C"]));
        let batch = RecordBatch::try_from_iter([("order_id", oid), ("sku", sku)]).expect("batch");

        let node = ModifyValuesFromGroupedRecords::build(config(json!({
            "group_fields": ["order_id"],
            "items_key": "lines",
            "output_field": "doc",
            "item_mappings": [{ "source_field": "sku", "target_path": "product.sku" }]
        })))
        .expect("build");

        let out = collect(node, vec![batch]).await.expect("run");
        assert_eq!(out[0].num_rows(), 2);
        let docs = out[0]
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("str");
        let first: Value = serde_json::from_str(docs.value(0)).expect("json");
        assert_eq!(first["order_id"], "O1");
        assert_eq!(first["lines"].as_array().expect("arr").len(), 2);
    }
}
