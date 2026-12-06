//! `extract_to_records`: parses a hierarchical JSON field from incoming
//! records and expands nested arrays or objects into flat records.
//!
//! ```yaml
//! - id: explode_items
//!   type: extract_to_records
//!   source_field: payload
//!   loop_path: "$.items[*]"
//!   fields:
//!     - { name: sku, path: "$.sku" }
//!     - { name: qty, path: "$.qty", type: integer }
//!   outer: true
//!   drop_source: true
//! ```

use std::sync::Arc;

use arrow_array::builder::StringBuilder;
use arrow_array::{Array as _, ArrayRef, RecordBatch, StringArray, UInt32Array};
use arrow_schema::{DataType, Field, Schema};
use arrow_select::filter::filter_record_batch;
use arrow_select::take::take;
use schemars::JsonSchema;
use serde::Deserialize;
use serde_json::Value;
use serde_json_path::JsonPath;
use smeltd_core::{Diagnostic, KeyPath};

use super::file_read::{self, TextField, Typing, arrow_problem};
use super::hierarchical_json_input::json_to_text;
use super::json_input::JsonField;
use super::keys::find as find_field;
use crate::pipeline::{BATCH_ROWS, Node, NodeFuture, NodeIo, Rejection};
use crate::registry::{Category, NodeSpec};

/// Node type marker.
pub struct ExtractToRecords;

/// Config of [`ExtractToRecords`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ExtractToRecordsConfig {
    /// Incoming `json` or `string` field containing the hierarchical payload.
    #[schemars(extend("x-smeltd-widget" = "field"))]
    pub source_field: String,
    /// JSONPath selecting each nested node to become an output record (default `"$"`).
    #[serde(default = "default_loop")]
    pub loop_path: String,
    /// Fields extracted relative to each matched loop node.
    pub fields: Vec<JsonField>,
    /// When true (default), records whose `loop_path` matches nothing (or
    /// whose `source_field` is null) still emit once with null extracted fields.
    #[serde(default = "yes")]
    pub outer: bool,
    /// Remove `source_field` from the emitted records (default `false`).
    #[serde(default)]
    pub drop_source: bool,
}

/// Default `loop_path`.
fn default_loop() -> String {
    "$".to_owned()
}

/// Default `true`.
fn yes() -> bool {
    true
}

impl NodeSpec for ExtractToRecords {
    const TYPE: &'static str = "extract_to_records";
    const CATEGORY: Category = Category::Input;
    const ICON: &'static str = "unfold-vertical";
    type Config = ExtractToRecordsConfig;
    const DESCRIPTION: &'static str = "Parses a hierarchical JSON field from incoming records and expands nested arrays or objects into flat records.";
    const EXAMPLE: &'static str = r#"- id: explode_items
  type: extract_to_records
  source_field: payload
  loop_path: "$.items[*]"
  fields:
    - { name: sku, path: "$.sku" }
    - { name: qty, path: "$.qty", type: integer }
  outer: true
"#;

    /// Checks `source_field`, `loop_path`, and every extracted field.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        Ok(Box::new(Extractor {
            spec: check(config)?,
        }))
    }
}

/// Checked runtime spec.
struct Checked {
    /// Source field name.
    source_field: String,
    /// Compiled loop JSONPath.
    loop_path: JsonPath,
    /// Compiled relative field paths.
    field_paths: Vec<JsonPath>,
    /// Typing for extracted fields.
    typing: Typing,
    /// Emit parent with nulls when 0 nodes match.
    outer: bool,
    /// Drop source field from output.
    drop_source: bool,
}

/// Validates config and compiles all JSONPaths.
fn check(c: ExtractToRecordsConfig) -> Result<Checked, Diagnostic> {
    if c.source_field.trim().is_empty() {
        return Err(Diagnostic::error("\"source_field\" can't be empty.")
            .at_path(KeyPath::root().key("source_field")));
    }
    let loop_path = JsonPath::parse(&c.loop_path).map_err(|e| {
        Diagnostic::error(format!("\"{}\" is not a valid JSONPath.", c.loop_path))
            .with_detail(e.to_string())
            .at_path(KeyPath::root().key("loop_path"))
    })?;
    if c.fields.is_empty() {
        return Err(
            Diagnostic::error("List at least one field under \"fields\".")
                .at_path(KeyPath::root().key("fields")),
        );
    }
    let mut field_paths = Vec::with_capacity(c.fields.len());
    let mut text_fields = Vec::with_capacity(c.fields.len());
    for (i, f) in c.fields.into_iter().enumerate() {
        let base = KeyPath::root().key("fields").index(i);
        let path = JsonPath::parse(&f.path).map_err(|e| {
            Diagnostic::error(format!("\"{}\" is not a valid JSONPath.", f.path))
                .with_detail(e.to_string())
                .at_path(base.key("path"))
        })?;
        field_paths.push(path);
        text_fields.push(TextField {
            name: f.name,
            ty: f.ty,
            scale: f.scale,
            format: f.format,
            width: None,
        });
    }
    file_read::check_fields(&text_fields, false)?;
    let typing = Typing::new(&text_fields, None)?;
    Ok(Checked {
        source_field: c.source_field,
        loop_path,
        field_paths,
        typing,
        outer: c.outer,
        drop_source: c.drop_source,
    })
}

/// Runnable [`ExtractToRecords`].
struct Extractor {
    /// Checked spec.
    spec: Checked,
}

impl Node for Extractor {
    /// Extracts nested nodes from every incoming batch.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let col_names: Vec<String> = self
                .spec
                .typing
                .output_fields()
                .iter()
                .map(|f| f.name().clone())
                .collect();
            let null_row = vec![None; col_names.len()];

            while let Some(batch) = io.input.recv().await {
                let src_idx = find_field(
                    batch.schema_ref(),
                    &self.spec.source_field,
                    KeyPath::root().key("source_field"),
                )?;
                let col = batch.column(src_idx);
                if col.data_type() != &DataType::Utf8 {
                    return Err(Diagnostic::error(format!(
                        "Field \"{}\" must be json or string, not {}.",
                        self.spec.source_field,
                        col.data_type()
                    ))
                    .at_path(KeyPath::root().key("source_field")));
                }
                for name in &col_names {
                    let exists = batch.schema().field_with_name(name).is_ok();
                    if exists && !(self.spec.drop_source && name == &self.spec.source_field) {
                        return Err(Diagnostic::error(format!(
                            "The incoming records already have a field \"{name}\"."
                        )));
                    }
                }
                let arr = col
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .expect("checked Utf8");
                let mut picks: Vec<u32> = Vec::with_capacity(batch.num_rows());
                let mut rows_out: Vec<Vec<Option<String>>> = Vec::with_capacity(batch.num_rows());
                let mut rejections: Vec<Rejection> = Vec::new();

                for row_idx in 0..batch.num_rows() {
                    if !arr.is_valid(row_idx) {
                        if self.spec.outer {
                            picks.push(row_idx as u32);
                            rows_out.push(null_row.clone());
                        }
                        continue;
                    }
                    let doc: Value = match serde_json::from_str(arr.value(row_idx)) {
                        Ok(v) => v,
                        Err(e) => {
                            rejections.push(
                                Rejection::new(row_idx, "bad_json", e.to_string())
                                    .on_field(&self.spec.source_field),
                            );
                            continue;
                        }
                    };
                    let matched = self.spec.loop_path.query(&doc).all();
                    if matched.is_empty() {
                        if self.spec.outer {
                            picks.push(row_idx as u32);
                            rows_out.push(null_row.clone());
                        }
                    } else {
                        for node in matched {
                            let vals: Vec<Option<String>> = self
                                .spec
                                .field_paths
                                .iter()
                                .map(|p| p.query(node).first().and_then(json_to_text))
                                .collect();
                            picks.push(row_idx as u32);
                            rows_out.push(vals);
                        }
                    }
                }

                if !picks.is_empty() {
                    for chunk_start in (0..picks.len()).step_by(BATCH_ROWS) {
                        let end = (chunk_start + BATCH_ROWS).min(picks.len());
                        let raw = build_raw(&col_names, &rows_out[chunk_start..end])?;
                        let (typed_cols, bad) = self.spec.typing.columns(&raw, 1, None)?;
                        let typed_schema =
                            Arc::new(Schema::new(self.spec.typing.output_fields().clone()));
                        let typed = RecordBatch::try_new(typed_schema, typed_cols)
                            .map_err(arrow_problem)?;
                        let (typed, kept_picks) = if bad.is_empty() {
                            (typed, picks[chunk_start..end].to_vec())
                        } else {
                            let mask = file_read::keep_mask(&bad);
                            let kept: Vec<u32> = picks[chunk_start..end]
                                .iter()
                                .enumerate()
                                .filter_map(|(i, &p)| mask.value(i).then_some(p))
                                .collect();
                            for r in bad.into_iter().flatten() {
                                rejections.push(Rejection {
                                    row: picks[chunk_start + r.row] as usize,
                                    ..r
                                });
                            }
                            (
                                filter_record_batch(&typed, &mask).map_err(arrow_problem)?,
                                kept,
                            )
                        };
                        if !kept_picks.is_empty() {
                            let take_idx = UInt32Array::from(kept_picks);
                            let mut fields: Vec<Field> = Vec::new();
                            let mut cols: Vec<ArrayRef> = Vec::new();
                            for (ci, f) in batch.schema().fields().iter().enumerate() {
                                if self.spec.drop_source && ci == src_idx {
                                    continue;
                                }
                                fields.push(f.as_ref().clone());
                                cols.push(
                                    take(batch.column(ci).as_ref(), &take_idx, None)
                                        .map_err(arrow_problem)?,
                                );
                            }
                            for f in typed.schema().fields() {
                                fields.push(f.as_ref().clone());
                            }
                            cols.extend(typed.columns().iter().cloned());
                            let out = RecordBatch::try_new(
                                Arc::new(Schema::new_with_metadata(
                                    fields,
                                    batch.schema().metadata().clone(),
                                )),
                                cols,
                            )
                            .map_err(arrow_problem)?;
                            if !io.output.send(out).await {
                                return Ok(());
                            }
                        }
                    }
                }
                if !io.output.reject(&batch, &rejections).await? {
                    return Ok(());
                }
            }
            Ok(())
        })
    }
}

/// Builds an all-`Utf8` `RecordBatch` for typing.
fn build_raw(names: &[String], rows: &[Vec<Option<String>>]) -> Result<RecordBatch, Diagnostic> {
    let n = rows.len();
    let mut fields = Vec::with_capacity(names.len());
    let mut cols: Vec<ArrayRef> = Vec::with_capacity(names.len());
    for (ci, name) in names.iter().enumerate() {
        fields.push(Field::new(name, DataType::Utf8, true));
        let mut b = StringBuilder::with_capacity(n, n * 16);
        for r in rows {
            b.append_option(r[ci].as_deref());
        }
        cols.push(Arc::new(b.finish()));
    }
    RecordBatch::try_new(Arc::new(Schema::new(fields)), cols).map_err(arrow_problem)
}

#[cfg(test)]
mod tests {
    use arrow_array::Int64Array;
    use arrow_array::cast::AsArray as _;
    use arrow_array::types::Int64Type;
    use serde_json::json;

    use super::*;
    use crate::nodes::testing::config;
    use crate::pipeline::run_detached_rejecting;

    /// Explodes nested array items into flat rows, drops source, handles outer & bad JSON.
    #[tokio::test]
    async fn expands_nested_arrays_and_rejects_bad_json() {
        let node = ExtractToRecords::build(config(json!({
            "source_field": "payload",
            "loop_path": "$.items[*]",
            "fields": [
                { "name": "sku", "path": "$.sku" },
                { "name": "qty", "path": "$.qty", "type": "integer" }
            ],
            "outer": true,
            "drop_source": true
        })))
        .expect("build");
        let b = RecordBatch::try_from_iter([
            (
                "order_id",
                Arc::new(Int64Array::from(vec![1, 2, 3])) as ArrayRef,
            ),
            (
                "payload",
                Arc::new(StringArray::from(vec![
                    Some(r#"{"items":[{"sku":"A","qty":2},{"sku":"B","qty":5}]}"#),
                    Some(r#"{"items":[]}"#),
                    Some("not-json"),
                ])) as ArrayRef,
            ),
        ])
        .expect("batch");
        let d = run_detached_rejecting(node, Some(vec![b]), Vec::new(), &[])
            .await
            .expect("runs");
        assert_eq!((d.records_out, d.records_error), (3, 1));
        assert!(d.batches[0].column_by_name("payload").is_none());
        let oids: Vec<i64> = d.batches[0]
            .column_by_name("order_id")
            .expect("oid")
            .as_primitive::<Int64Type>()
            .values()
            .to_vec();
        assert_eq!(oids, [1, 1, 2]);
        let skus: Vec<Option<&str>> = d.batches[0]
            .column_by_name("sku")
            .expect("sku")
            .as_string::<i32>()
            .iter()
            .collect();
        assert_eq!(skus, [Some("A"), Some("B"), None]);
    }

    /// Config checks: empty fields, blank source_field, invalid JSONPath, unknown keys.
    #[test]
    fn checks_config() {
        assert!(
            ExtractToRecords::build(config(
                json!({ "source_field": " ", "fields": [{ "name": "a", "path": "$.a" }] })
            ))
            .is_err()
        );
        assert!(
            ExtractToRecords::build(config(json!({ "source_field": "s", "fields": [] }))).is_err()
        );
        assert!(ExtractToRecords::build(config(json!({ "source_field": "s", "loop_path": "$[", "fields": [{ "name": "a", "path": "$.a" }] }))).is_err());
        assert!(
            serde_json::from_value::<ExtractToRecordsConfig>(
                json!({ "source_field": "s", "fields": [], "nope": 1 })
            )
            .is_err()
        );
    }
}
