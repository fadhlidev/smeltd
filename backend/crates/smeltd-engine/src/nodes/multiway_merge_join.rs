//! `multiway_merge_join`: joins two or more input streams on shared key fields.
//!
//! Supports `inner` and `full_outer` join modes across N streams delivered via
//! `NodeSpec::SEPARATE_INPUTS`. Each stream is materialized by key and merged in
//! sorted key order, outputting combined columns (suffixed with `_{stream}` on
//! non-key name collisions).

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch, StringArray};
use arrow_cast::display::array_value_to_string;
use arrow_schema::{DataType, Field, Schema};
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};

/// Join mode for [`MultiwayMergeJoin`].
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum MultiwayJoinType {
    /// Emit rows only for keys present in every input stream.
    #[default]
    Inner,
    /// Emit rows for every key present in at least one input stream (missing sides are null).
    FullOuter,
}

/// Node type marker for `multiway_merge_join`.
pub struct MultiwayMergeJoin;

/// Config of [`MultiwayMergeJoin`].
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct MultiwayMergeJoinConfig {
    /// Key field names shared across every input stream.
    pub join_fields: Vec<String>,
    /// Join mode (`inner` or `full_outer`; default `inner`).
    #[serde(default)]
    pub join_type: MultiwayJoinType,
}

impl NodeSpec for MultiwayMergeJoin {
    const TYPE: &'static str = "multiway_merge_join";
    const CATEGORY: Category = Category::Join;
    const ICON: &'static str = "git-merge";
    const SEPARATE_INPUTS: bool = true;
    type Config = MultiwayMergeJoinConfig;
    const DESCRIPTION: &'static str = "Joins two or more input streams on shared key fields using inner or full outer join semantics.";
    const EXAMPLE: &'static str = r#"- id: merge_all
  type: multiway_merge_join
  join_fields: [customer_id]
  join_type: inner
"#;

    /// Validates that at least one non-blank join field is configured.
    fn build(c: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        if c.join_fields.is_empty() || c.join_fields.iter().any(|f| f.trim().is_empty()) {
            return Err(Diagnostic::error(
                "`join_fields` must contain at least one non-blank field name.",
            )
            .at_path(KeyPath::root().key("join_fields")));
        }
        Ok(Box::new(JoinRunner(c)))
    }
}

/// Runnable form of [`MultiwayMergeJoin`].
struct JoinRunner(MultiwayMergeJoinConfig);

/// One flattened row of stringified values from a single input stream.
type StreamRow = Vec<Option<String>>;

/// Materialized representation of one input stream.
struct StreamData {
    /// Stream label (from link).
    label: String,
    /// Column names in the stream.
    columns: Vec<String>,
    /// Rows grouped by composite key vector.
    by_key: BTreeMap<Vec<String>, Vec<StreamRow>>,
}

impl Node for JoinRunner {
    /// Reads all input streams, groups rows by `join_fields`, and emits merged rows in sorted key order.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let cfg = self.0;
            if io.streams.is_empty() {
                // Fallback: single main input stream acts as 1-way pass-through.
                while let Some(batch) = io.input.recv().await {
                    if !io.output.send(batch).await {
                        break;
                    }
                }
                return Ok(());
            }

            let mut streams = Vec::with_capacity(io.streams.len());
            for (label, mut input) in io.streams {
                let mut columns: Option<Vec<String>> = None;
                let mut by_key: BTreeMap<Vec<String>, Vec<StreamRow>> = BTreeMap::new();
                while let Some(batch) = input.recv().await {
                    if io.env.cancel.is_cancelled() {
                        return Ok(());
                    }
                    let schema = batch.schema();
                    if columns.is_none() {
                        columns = Some(schema.fields().iter().map(|f| f.name().clone()).collect());
                    }
                    let key_indices: Vec<usize> = cfg
                        .join_fields
                        .iter()
                        .map(|k| {
                            schema.index_of(k).map_err(|_| {
                                Diagnostic::error(format!(
                                    "Join field `{k}` not found in stream `{label}`."
                                ))
                            })
                        })
                        .collect::<Result<_, _>>()?;

                    for row in 0..batch.num_rows() {
                        let key: Vec<String> = key_indices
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
                        let vals: StreamRow = (0..batch.num_columns())
                            .map(|c| {
                                let col = batch.column(c);
                                if col.is_null(row) {
                                    None
                                } else {
                                    Some(array_value_to_string(col, row).unwrap_or_default())
                                }
                            })
                            .collect();
                        by_key.entry(key).or_default().push(vals);
                    }
                }
                streams.push(StreamData {
                    label: label.into_string(),
                    columns: columns.unwrap_or_default(),
                    by_key,
                });
            }

            // Collect unified sorted key set.
            let mut all_keys: Vec<Vec<String>> = Vec::new();
            let mut seen = std::collections::BTreeSet::new();
            for s in &streams {
                for k in s.by_key.keys() {
                    if seen.insert(k.clone()) {
                        all_keys.push(k.clone());
                    }
                }
            }
            all_keys.sort();

            // Build output schema: join_fields first, then non-key columns from each stream.
            let mut out_names: Vec<String> = cfg.join_fields.clone();
            let mut stream_col_plans: Vec<Vec<usize>> = Vec::with_capacity(streams.len());
            for (s_idx, s) in streams.iter().enumerate() {
                let mut keep = Vec::new();
                for (c_idx, col_name) in s.columns.iter().enumerate() {
                    if cfg.join_fields.iter().any(|k| k == col_name) {
                        continue;
                    }
                    keep.push(c_idx);
                    let final_name = if out_names.contains(col_name) {
                        format!(
                            "{col_name}_{}",
                            if s.label.is_empty() {
                                s_idx.to_string()
                            } else {
                                s.label.clone()
                            }
                        )
                    } else {
                        col_name.clone()
                    };
                    out_names.push(final_name);
                }
                stream_col_plans.push(keep);
            }

            let mut out_cols: Vec<Vec<Option<String>>> = vec![Vec::new(); out_names.len()];

            for key in all_keys {
                let matches: Vec<Vec<Option<&StreamRow>>> = streams
                    .iter()
                    .map(|s| match s.by_key.get(&key) {
                        Some(rows) => rows.iter().map(Some).collect(),
                        None => vec![None],
                    })
                    .collect();

                if cfg.join_type == MultiwayJoinType::Inner
                    && matches.iter().any(|m| m.len() == 1 && m[0].is_none())
                {
                    continue;
                }

                // Cartesian product across matched rows from each stream for this key.
                let mut combos: Vec<Vec<Option<&StreamRow>>> = vec![Vec::new()];
                for m in &matches {
                    let mut next = Vec::with_capacity(combos.len() * m.len());
                    for prefix in &combos {
                        for item in m {
                            let mut row = prefix.clone();
                            row.push(*item);
                            next.push(row);
                        }
                    }
                    combos = next;
                }

                for combo in combos {
                    let mut col_cursor = 0;
                    for k_val in &key {
                        out_cols[col_cursor].push(Some(k_val.clone()));
                        col_cursor += 1;
                    }
                    for (s_idx, maybe_row) in combo.iter().enumerate() {
                        for &src_idx in &stream_col_plans[s_idx] {
                            let val = maybe_row.and_then(|r| r.get(src_idx).cloned().flatten());
                            out_cols[col_cursor].push(val);
                            col_cursor += 1;
                        }
                    }
                }
            }

            if out_cols.first().map(|c| c.is_empty()).unwrap_or(true) {
                return Ok(());
            }

            let fields: Vec<Field> = out_names
                .iter()
                .map(|n| Field::new(n, DataType::Utf8, true))
                .collect();
            let arrays: Vec<ArrayRef> = out_cols
                .into_iter()
                .map(|vals| Arc::new(StringArray::from(vals)) as ArrayRef)
                .collect();
            let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays)
                .map_err(|e| Diagnostic::error(format!("multiway_merge_join batch error: {e}")))?;
            let _ = io.output.send(batch).await;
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
    use crate::nodes::testing::config;
    use crate::pipeline::run_detached_streams;

    /// Builds a 2-column string batch.
    fn two_col(k: &[&str], v_name: &str, v: &[&str]) -> RecordBatch {
        let kc: ArrayRef = Arc::new(StringArray::from(k.to_vec()));
        let vc: ArrayRef = Arc::new(StringArray::from(v.to_vec()));
        RecordBatch::try_from_iter([("id", kc), (v_name, vc)]).expect("batch")
    }

    #[tokio::test]
    async fn joins_three_streams_inner_and_full_outer() {
        let s1 = two_col(&["1", "2"], "name", &["Alice", "Bob"]);
        let s2 = two_col(&["1", "2"], "dept", &["Eng", "Sales"]);
        let s3 = two_col(&["1", "3"], "tier", &["Gold", "Silver"]);

        let inner = MultiwayMergeJoin::build(config(json!({
            "join_fields": ["id"],
            "join_type": "inner"
        })))
        .expect("build");
        let out = run_detached_streams(
            inner,
            vec![
                ("s1".into(), vec![s1.clone()]),
                ("s2".into(), vec![s2.clone()]),
                ("s3".into(), vec![s3.clone()]),
            ],
            &[],
        )
        .await
        .expect("run");
        assert_eq!(out.batches.len(), 1);
        assert_eq!(out.batches[0].num_rows(), 1);

        let outer = MultiwayMergeJoin::build(config(json!({
            "join_fields": ["id"],
            "join_type": "full_outer"
        })))
        .expect("build");
        let out_full = run_detached_streams(
            outer,
            vec![
                ("s1".into(), vec![s1]),
                ("s2".into(), vec![s2]),
                ("s3".into(), vec![s3]),
            ],
            &[],
        )
        .await
        .expect("run");
        assert_eq!(out_full.batches[0].num_rows(), 3);
    }
}
