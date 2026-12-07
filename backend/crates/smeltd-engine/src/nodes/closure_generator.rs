//! `closure_generator`: builds a reflexive-transitive closure table
//! (`parent`, `child`, `distance`) from parent-child hierarchy records.
//!
//! ```yaml
//! - id: build_closure
//!   type: closure_generator
//!   parent_field: manager_id
//!   child_field: employee_id
//!   distance_field: depth
//! ```

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::sync::Arc;

use arrow_array::builder::{Int64Builder, StringBuilder};
use arrow_array::{ArrayRef, RecordBatch};
use arrow_cast::display::array_value_to_string;
use arrow_schema::{DataType, Field, Schema};
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use crate::pipeline::{BATCH_ROWS, Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};

/// Node type marker.
pub struct ClosureGenerator;

/// Config of [`ClosureGenerator`].
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ClosureGeneratorConfig {
    /// Input column holding parent identifiers.
    pub parent_field: String,
    /// Input column holding child identifiers.
    pub child_field: String,
    /// Output column holding ancestor-descendant hop count (default `"distance"`).
    #[serde(default = "default_distance_field")]
    pub distance_field: String,
    /// Include self-links `(node, node, 0)` (default `true`).
    #[serde(default = "default_include_self")]
    pub include_self: bool,
}

/// Default `distance_field`.
fn default_distance_field() -> String {
    "distance".to_string()
}

/// Default `include_self: true`.
fn default_include_self() -> bool {
    true
}

impl NodeSpec for ClosureGenerator {
    const TYPE: &'static str = "closure_generator";
    const CATEGORY: Category = Category::Transform;
    const ICON: &'static str = "git-fork";
    type Config = ClosureGeneratorConfig;
    const DESCRIPTION: &'static str = "Generates a reflexive-transitive closure table (parent, child, distance) from parent-child hierarchy records.";
    const EXAMPLE: &'static str = r#"- id: build_closure
  type: closure_generator
  parent_field: manager_id
  child_field: employee_id
  distance_field: depth
"#;

    /// Validates non-blank `parent_field`, `child_field`, and `distance_field`.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        for (key, val) in [
            ("parent_field", &config.parent_field),
            ("child_field", &config.child_field),
            ("distance_field", &config.distance_field),
        ] {
            if val.trim().is_empty() {
                return Err(Diagnostic::error(format!("`{key}` must not be blank."))
                    .at_path(KeyPath::root().key(key)));
            }
        }
        Ok(Box::new(Runner { config }))
    }
}

/// Runnable `closure_generator` node.
struct Runner {
    /// Validated config.
    config: ClosureGeneratorConfig,
}

impl Node for Runner {
    /// Collects parent-child edges, computes all ancestor-descendant pairs
    /// safely (guarding against cycles), and emits the closure table.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let mut parent_of: BTreeMap<String, Option<String>> = BTreeMap::new();
            let mut all_nodes: BTreeSet<String> = BTreeSet::new();

            while let Some(batch) = io.input.recv().await {
                if io.env.cancel.is_cancelled() {
                    return Ok(());
                }
                let schema = batch.schema();
                let p_idx = schema.index_of(&self.config.parent_field).map_err(|_| {
                    Diagnostic::error(format!(
                        "Column \"{}\" not found in input.",
                        self.config.parent_field
                    ))
                })?;
                let c_idx = schema.index_of(&self.config.child_field).map_err(|_| {
                    Diagnostic::error(format!(
                        "Column \"{}\" not found in input.",
                        self.config.child_field
                    ))
                })?;

                let p_col = batch.column(p_idx);
                let c_col = batch.column(c_idx);
                for row in 0..batch.num_rows() {
                    if c_col.is_null(row) {
                        continue;
                    }
                    let child = array_value_to_string(c_col, row).unwrap_or_default();
                    let parent = if p_col.is_null(row) {
                        None
                    } else {
                        let s = array_value_to_string(p_col, row).unwrap_or_default();
                        (!s.is_empty()).then_some(s)
                    };
                    if let Some(p) = &parent {
                        all_nodes.insert(p.clone());
                    }
                    all_nodes.insert(child.clone());
                    parent_of.insert(child, parent);
                }
            }

            let mut rows: Vec<(String, String, i64)> = Vec::new();
            for node in &all_nodes {
                if self.config.include_self {
                    rows.push((node.clone(), node.clone(), 0));
                }
                let mut cur = node.as_str();
                let mut dist = 0i64;
                let mut visited = HashSet::new();
                visited.insert(cur);

                while let Some(Some(parent)) = parent_of.get(cur) {
                    if !visited.insert(parent.as_str()) {
                        // Cycle detected: stop climbing for this node.
                        break;
                    }
                    dist += 1;
                    rows.push((parent.clone(), node.clone(), dist));
                    cur = parent.as_str();
                }
            }

            let schema = Arc::new(Schema::new(vec![
                Field::new(&self.config.parent_field, DataType::Utf8, false),
                Field::new(&self.config.child_field, DataType::Utf8, false),
                Field::new(&self.config.distance_field, DataType::Int64, false),
            ]));
            for chunk in rows.chunks(BATCH_ROWS) {
                if io.env.cancel.is_cancelled() {
                    break;
                }
                let mut p_b = StringBuilder::new();
                let mut c_b = StringBuilder::new();
                let mut d_b = Int64Builder::new();
                for (p, c, d) in chunk {
                    p_b.append_value(p);
                    c_b.append_value(c);
                    d_b.append_value(*d);
                }
                let batch = RecordBatch::try_new(
                    Arc::clone(&schema),
                    vec![
                        Arc::new(p_b.finish()) as ArrayRef,
                        Arc::new(c_b.finish()) as ArrayRef,
                        Arc::new(d_b.finish()) as ArrayRef,
                    ],
                )
                .map_err(|e| {
                    Diagnostic::error("Failed to build closure batch.").with_detail(e.to_string())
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
    use arrow_array::{Int64Array, StringArray};
    use serde_json::json;

    use super::*;
    use crate::nodes::testing::{collect, config};

    #[tokio::test]
    async fn builds_transitive_closure_table() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("parent", DataType::Utf8, true),
            Field::new("child", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec![None, Some("1"), Some("2")])),
                Arc::new(StringArray::from(vec!["1", "2", "3"])),
            ],
        )
        .expect("batch");

        let cfg: ClosureGeneratorConfig = config(json!({
            "parent_field": "parent",
            "child_field": "child",
            "distance_field": "depth"
        }));
        let out = collect(ClosureGenerator::build(cfg).expect("build"), vec![batch])
            .await
            .expect("run");
        // (1,1,0), (2,2,0), (1,2,1), (3,3,0), (2,3,1), (1,3,2) => 6 rows
        assert_eq!(out[0].num_rows(), 6);
        let depths = out[0]
            .column(2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("i64");
        assert!(depths.values().contains(&2));
    }
}
