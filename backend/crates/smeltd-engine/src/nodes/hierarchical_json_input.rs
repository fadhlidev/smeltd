//! `hierarchical_json_input`: loads JSON documents from files or an incoming
//! stream field, keeping nested objects and arrays intact in a `json` field
//! (with optional additional typed fields extracted relative to each matched
//! root node).
//!
//! ```yaml
//! - id: load_events
//!   type: hierarchical_json_input
//!   file: in/events.json
//!   root_path: "$[*]"
//!   target_field: payload
//!   fields:
//!     - { name: id, path: "$.id", type: integer }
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
use smeltd_core::{Diagnostic, KeyPath, ValueType};

use super::file_read::{self, TextField, Typing, arrow_problem};
use super::json_input::JsonField;
use super::keys::find as find_field;
use crate::pipeline::{BATCH_ROWS, Node, NodeFuture, NodeIo, Rejection};
use crate::registry::{Category, NodeSpec};
use crate::types;

/// Node type marker.
pub struct HierarchicalJsonInput;

/// Config of [`HierarchicalJsonInput`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct HierarchicalJsonInputConfig {
    /// File or glob pattern to read (mutually exclusive with `source_field`).
    /// Supports `.gz`, `.zip!`, and remote VFS URLs.
    #[serde(default)]
    pub file: Option<String>,
    /// Login for remote files (`s3://`, `gs://`, `azblob://`, `ftp://`,
    /// `sftp://`, `http://`): name of a file in `storages/`.
    #[serde(default)]
    pub storage: Option<crate::vfs::StorageRef>,
    /// Incoming text/json field holding the JSON documents (mutually exclusive with `file`).
    #[serde(default)]
    #[schemars(extend("x-smeltd-widget" = "field"))]
    pub source_field: Option<String>,
    /// Optional extra text field holding the source file path (file mode only).
    #[serde(default)]
    pub file_name_field: Option<String>,
    /// JSONPath selecting each root node to emit as one record (default `"$"`).
    #[serde(default = "default_root")]
    pub root_path: String,
    /// Output `json` field holding each matched node (default `"document"`).
    #[serde(default = "default_target")]
    pub target_field: String,
    /// Optional additional fields extracted relative to each matched root node.
    #[serde(default)]
    pub fields: Vec<JsonField>,
}

/// Default `root_path`.
fn default_root() -> String {
    "$".to_owned()
}

/// Default `target_field`.
fn default_target() -> String {
    "document".to_owned()
}

impl NodeSpec for HierarchicalJsonInput {
    const TYPE: &'static str = "hierarchical_json_input";
    const CATEGORY: Category = Category::Input;
    const ICON: &'static str = "file-json";
    type Config = HierarchicalJsonInputConfig;
    const DESCRIPTION: &'static str = "Loads JSON documents from files or a stream field, preserving nested JSON structures in a `json` column with optional extracted fields.";
    const EXAMPLE: &'static str = r#"- id: load_events
  type: hierarchical_json_input
  file: in/events.json
  root_path: "$[*]"
  target_field: payload
  fields:
    - { name: id, path: "$.id", type: integer }
"#;

    /// Validates source, paths, target field, and extracted fields.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        Ok(Box::new(Loader {
            spec: check(config)?,
        }))
    }
}

/// Source of JSON documents.
enum Source {
    /// Read from file(s).
    File {
        /// File path or glob pattern.
        file: String,
        /// Optional remote storage.
        storage: Option<crate::vfs::StorageRef>,
        /// Optional source file name column.
        name_field: Option<String>,
    },
    /// Read from incoming stream field.
    Field(String),
}

/// Checked runtime spec.
struct Checked {
    /// File or field source.
    source: Source,
    /// Compiled root JSONPath.
    root_path: JsonPath,
    /// Compiled relative field paths.
    field_paths: Vec<JsonPath>,
    /// Typing for `target_field` followed by `fields`.
    typing: Typing,
}

/// Validates config and compiles all JSONPaths.
fn check(c: HierarchicalJsonInputConfig) -> Result<Checked, Diagnostic> {
    let source = match (c.file, c.source_field) {
        (Some(_), Some(_)) => {
            return Err(
                Diagnostic::error("Set either \"file\" or \"source_field\", not both.")
                    .at_path(KeyPath::root().key("source_field")),
            );
        }
        (None, None) => {
            return Err(Diagnostic::error("Set \"file\" or \"source_field\".")
                .at_path(KeyPath::root().key("file")));
        }
        (Some(file), None) => {
            file_read::check_file(&file)?;
            if let Some(ref nf) = c.file_name_field {
                let names = std::iter::once(c.target_field.as_str())
                    .chain(c.fields.iter().map(|f| f.name.as_str()));
                file_read::check_name_field(nf, names)?;
            }
            Source::File {
                file,
                storage: c.storage,
                name_field: c.file_name_field,
            }
        }
        (None, Some(field)) => {
            if field.trim().is_empty() {
                return Err(Diagnostic::error("\"source_field\" can't be empty.")
                    .at_path(KeyPath::root().key("source_field")));
            }
            if c.file_name_field.is_some() {
                return Err(Diagnostic::error(
                    "\"file_name_field\" can only be used with \"file\".",
                )
                .at_path(KeyPath::root().key("file_name_field")));
            }
            Source::Field(field)
        }
    };
    if c.target_field.trim().is_empty() {
        return Err(Diagnostic::error("\"target_field\" can't be empty.")
            .at_path(KeyPath::root().key("target_field")));
    }
    let root_path = JsonPath::parse(&c.root_path).map_err(|e| {
        Diagnostic::error(format!("\"{}\" is not a valid JSONPath.", c.root_path))
            .with_detail(e.to_string())
            .at_path(KeyPath::root().key("root_path"))
    })?;
    let mut field_paths = Vec::with_capacity(c.fields.len());
    let mut text_fields = Vec::with_capacity(c.fields.len() + 1);
    text_fields.push(TextField {
        name: c.target_field.clone(),
        ty: ValueType::Json,
        scale: None,
        format: types::Format::default(),
        width: None,
    });
    for (i, f) in c.fields.into_iter().enumerate() {
        let base = KeyPath::root().key("fields").index(i);
        if f.name == c.target_field {
            return Err(Diagnostic::error(format!(
                "Field \"{}\" clashes with \"target_field\".",
                f.name
            ))
            .at_path(base.key("name")));
        }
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
    let origin = match &source {
        Source::File { name_field, .. } => name_field.as_deref(),
        Source::Field(_) => None,
    };
    let typing = Typing::new(&text_fields, origin)?;
    Ok(Checked {
        source,
        root_path,
        field_paths,
        typing,
    })
}

/// Runnable [`HierarchicalJsonInput`].
struct Loader {
    /// Checked spec.
    spec: Checked,
}

impl Node for Loader {
    /// Loads JSON from files or incoming records.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            match &self.spec.source {
                Source::File { file, storage, .. } => {
                    run_files(&self.spec, file, storage.as_ref(), &mut io).await
                }
                Source::Field(field) => run_field(&self.spec, field, &mut io).await,
            }
        })
    }
}

/// Formats one JSON value as text (strings unquoted, others compact JSON, null as `None`).
pub(crate) fn json_to_text(v: &Value) -> Option<String> {
    match v {
        Value::Null => None,
        Value::String(s) => Some(s.clone()),
        other => Some(other.to_string()),
    }
}

/// Extracts `target_field` (compact JSON) + relative `field_paths` from one matched node.
fn extract_node(node: &Value, paths: &[JsonPath]) -> Vec<Option<String>> {
    let mut row = Vec::with_capacity(paths.len() + 1);
    row.push(if node.is_null() {
        None
    } else {
        Some(node.to_string())
    });
    for p in paths {
        let val = p.query(node).first().and_then(json_to_text);
        row.push(val);
    }
    row
}

/// Builds a raw `Utf8` `RecordBatch` matching `schema`.
fn raw_batch(
    schema: arrow_schema::SchemaRef,
    rows: &[Vec<Option<String>>],
) -> Result<RecordBatch, Diagnostic> {
    let n = rows.len();
    let mut cols: Vec<ArrayRef> = Vec::with_capacity(schema.fields().len());
    for ci in 0..schema.fields().len() {
        let mut b = StringBuilder::with_capacity(n, n * 16);
        for r in rows {
            b.append_option(r[ci].as_deref());
        }
        cols.push(Arc::new(b.finish()));
    }
    RecordBatch::try_new(schema, cols).map_err(arrow_problem)
}

/// File mode execution.
async fn run_files(
    spec: &Checked,
    file: &str,
    storage: Option<&crate::vfs::StorageRef>,
    io: &mut NodeIo,
) -> Result<(), Diagnostic> {
    let place = io.vars.place(file, storage)?;
    let files = file_read::find_files(file, &place).await?;
    for p in files {
        let shown = p.shown();
        let mut chunks = file_read::open(&shown, &p, file_read::CHUNK_BYTES).await?;
        let mut bytes = Vec::new();
        while let Some(b) = chunks.next().await? {
            bytes.extend_from_slice(&b.to_bytes());
        }
        let doc: Value = serde_json::from_slice(&bytes).map_err(|e| {
            Diagnostic::error(format!("\"{shown}\" is not valid JSON.")).with_detail(e.to_string())
        })?;
        let origin = spec.typing.origin(shown);
        let mut read = 0_u64;
        let mut buf: Vec<Vec<Option<String>>> = Vec::with_capacity(BATCH_ROWS);
        for node in spec.root_path.query(&doc).all() {
            buf.push(extract_node(node, &spec.field_paths));
            if buf.len() >= BATCH_ROWS {
                let raw = raw_batch(spec.typing.raw_schema(), &buf)?;
                buf.clear();
                if !spec.typing.emit(raw, io, &mut read, Some(&origin)).await? {
                    return Ok(());
                }
            }
        }
        if !buf.is_empty() {
            let raw = raw_batch(spec.typing.raw_schema(), &buf)?;
            if !spec.typing.emit(raw, io, &mut read, Some(&origin)).await? {
                return Ok(());
            }
        }
    }
    Ok(())
}

/// Field mode execution.
async fn run_field(spec: &Checked, field: &str, io: &mut NodeIo) -> Result<(), Diagnostic> {
    let col_names: Vec<String> = spec
        .typing
        .output_fields()
        .iter()
        .map(|f| f.name().clone())
        .collect();
    let null_row = vec![None; col_names.len()];

    while let Some(batch) = io.input.recv().await {
        let idx = find_field(
            batch.schema_ref(),
            field,
            KeyPath::root().key("source_field"),
        )?;
        let col = batch.column(idx);
        if col.data_type() != &DataType::Utf8 {
            return Err(Diagnostic::error(format!(
                "Field \"{field}\" must be string or json, not {}.",
                col.data_type()
            ))
            .at_path(KeyPath::root().key("source_field")));
        }
        for f in &col_names {
            if batch.schema().field_with_name(f).is_ok() {
                return Err(Diagnostic::error(format!(
                    "The incoming records already have a field \"{f}\"."
                )));
            }
        }
        let arr = col
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("checked Utf8");
        let mut picks: Vec<u32> = Vec::with_capacity(batch.num_rows());
        let mut extracted: Vec<Vec<Option<String>>> = Vec::with_capacity(batch.num_rows());
        let mut rejections: Vec<Rejection> = Vec::new();

        for row_idx in 0..batch.num_rows() {
            if !arr.is_valid(row_idx) {
                picks.push(row_idx as u32);
                extracted.push(null_row.clone());
                continue;
            }
            let doc: Value = match serde_json::from_str(arr.value(row_idx)) {
                Ok(v) => v,
                Err(e) => {
                    rejections
                        .push(Rejection::new(row_idx, "bad_json", e.to_string()).on_field(field));
                    continue;
                }
            };
            let matches = spec.root_path.query(&doc).all();
            if matches.is_empty() {
                picks.push(row_idx as u32);
                extracted.push(null_row.clone());
            } else {
                for node in matches {
                    picks.push(row_idx as u32);
                    extracted.push(extract_node(node, &spec.field_paths));
                }
            }
        }

        if !picks.is_empty() {
            for chunk_start in (0..picks.len()).step_by(BATCH_ROWS) {
                let end = (chunk_start + BATCH_ROWS).min(picks.len());
                let raw = raw_batch(spec.typing.raw_schema(), &extracted[chunk_start..end])?;
                let (typed_cols, bad) = spec.typing.columns(&raw, 1, None)?;
                let typed_schema = Arc::new(Schema::new(spec.typing.output_fields().clone()));
                let typed =
                    RecordBatch::try_new(typed_schema, typed_cols).map_err(arrow_problem)?;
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
                    let mut fields: Vec<Field> = batch
                        .schema()
                        .fields()
                        .iter()
                        .map(|f| f.as_ref().clone())
                        .collect();
                    let mut cols: Vec<ArrayRef> =
                        Vec::with_capacity(fields.len() + typed.num_columns());
                    for c in batch.columns() {
                        cols.push(take(c.as_ref(), &take_idx, None).map_err(arrow_problem)?);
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
}

#[cfg(test)]
mod tests {
    use arrow_array::cast::AsArray as _;
    use arrow_array::types::Int64Type;
    use serde_json::json;

    use super::*;
    use crate::nodes::file_read::tests::{temp_dir, text};
    use crate::nodes::testing::config;
    use crate::pipeline::{run_detached, run_detached_rejecting};

    /// Reads JSON array from file into a `json` column plus typed extracted fields.
    #[tokio::test]
    async fn reads_file_preserving_nested_json() {
        let dir = temp_dir("hjson");
        let path = dir.join("events.json");
        std::fs::write(
            &path,
            r#"[{"id":1,"meta":{"a":true}},{"id":2,"meta":{"a":false}}]"#,
        )
        .expect("write");
        let node = HierarchicalJsonInput::build(config(json!({
            "file": text(&path),
            "root_path": "$[*]",
            "target_field": "doc",
            "fields": [
                { "name": "id", "path": "$.id", "type": "integer" },
                { "name": "meta", "path": "$.meta", "type": "json" }
            ]
        })))
        .expect("build");
        let d = run_detached(node, None, &[]).await.expect("runs");
        assert_eq!(d.rows(), 2);
        assert_eq!(
            types::value_type(d.batches[0].schema().field(0)),
            Some(ValueType::Json)
        );
        let ids: Vec<i64> = d.batches[0]
            .column(1)
            .as_primitive::<Int64Type>()
            .values()
            .to_vec();
        assert_eq!(ids, [1, 2]);
        assert_eq!(
            d.batches[0].column(2).as_string::<i32>().value(0),
            r#"{"a":true}"#
        );
    }

    /// Reads from `source_field`, handles nulls, and routes invalid JSON to error link.
    #[tokio::test]
    async fn reads_source_field_and_rejects_bad_json() {
        let node = HierarchicalJsonInput::build(config(json!({
            "source_field": "raw",
            "root_path": "$.items[*]",
            "target_field": "item"
        })))
        .expect("build");
        let b = RecordBatch::try_from_iter([(
            "raw",
            Arc::new(StringArray::from(vec![
                Some(r#"{"items":[1,2]}"#),
                None,
                Some("{bad"),
            ])) as ArrayRef,
        )])
        .expect("batch");
        let d = run_detached_rejecting(node, Some(vec![b]), Vec::new(), &[])
            .await
            .expect("runs");
        assert_eq!((d.records_out, d.records_error), (3, 1));
    }

    /// Validates mutually exclusive source, bad JSONPath, and clashing field names.
    #[test]
    fn checks_config() {
        assert!(HierarchicalJsonInput::build(config(json!({}))).is_err());
        assert!(
            HierarchicalJsonInput::build(config(json!({ "file": "a.json", "source_field": "s" })))
                .is_err()
        );
        assert!(
            HierarchicalJsonInput::build(config(json!({ "file": "a.json", "root_path": "$[" })))
                .is_err()
        );
        assert!(
            HierarchicalJsonInput::build(config(json!({
                "file": "a.json", "target_field": "x", "fields": [{ "name": "x", "path": "$.x" }]
            })))
            .is_err()
        );
    }
}
