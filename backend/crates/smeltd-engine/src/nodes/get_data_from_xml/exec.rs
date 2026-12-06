//! Runtime execution of `get_data_from_xml` in file mode and `source_field` mode.

use std::sync::Arc;

use arrow_array::builder::StringBuilder;
use arrow_array::{Array as _, ArrayRef, RecordBatch, StringArray, UInt32Array};
use arrow_schema::{DataType, Field, Schema};
use arrow_select::filter::filter_record_batch;
use arrow_select::take::take;
use roxmltree::Document;
use smeltd_core::{Diagnostic, KeyPath};

use super::{Checked, Source};
use crate::nodes::file_read::{self, arrow_problem};
use crate::nodes::keys::find as find_field;
use crate::pipeline::{BATCH_ROWS, Node, NodeFuture, NodeIo, Rejection};

/// Runnable `get_data_from_xml`.
pub(super) struct XmlReader {
    /// Checked spec.
    spec: Checked,
}

impl XmlReader {
    /// Creates an XML reader for a checked spec.
    pub(super) fn new(spec: Checked) -> Self {
        Self { spec }
    }
}

impl Node for XmlReader {
    /// Parses XML from files or incoming stream records and emits typed batches.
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

/// Extracts all configured field values from one matched XML node.
fn extract_row(spec: &Checked, node: roxmltree::Node<'_, '_>) -> Vec<Option<String>> {
    spec.field_xpaths
        .iter()
        .map(|xp| xp.eval_text(node, spec.ignore_namespaces))
        .collect()
}

/// Builds a raw all-`Utf8` `RecordBatch` matching `schema`.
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
        let text = String::from_utf8(bytes).map_err(|e| {
            Diagnostic::error(format!("\"{shown}\" is not valid UTF-8.")).with_detail(e.to_string())
        })?;
        let doc = Document::parse(&text).map_err(|e| {
            Diagnostic::error(format!("\"{shown}\" is not valid XML.")).with_detail(e.to_string())
        })?;
        let origin = spec.typing.origin(shown);
        let mut read = 0_u64;
        let mut buf: Vec<Vec<Option<String>>> = Vec::with_capacity(BATCH_ROWS);
        for node in spec.loop_xpath.select_nodes(&doc, spec.ignore_namespaces) {
            buf.push(extract_row(spec, node));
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

/// Stream-field mode execution.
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
                "Field \"{field}\" must be string, not {}.",
                col.data_type()
            ))
            .at_path(KeyPath::root().key("source_field")));
        }
        for name in &col_names {
            if batch.schema().field_with_name(name).is_ok() {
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
        let mut extracted: Vec<Vec<Option<String>>> = Vec::with_capacity(batch.num_rows());
        let mut rejections: Vec<Rejection> = Vec::new();

        for row_idx in 0..batch.num_rows() {
            if !arr.is_valid(row_idx) {
                if spec.outer {
                    picks.push(row_idx as u32);
                    extracted.push(null_row.clone());
                }
                continue;
            }
            let doc = match Document::parse(arr.value(row_idx)) {
                Ok(d) => d,
                Err(e) => {
                    rejections
                        .push(Rejection::new(row_idx, "bad_xml", e.to_string()).on_field(field));
                    continue;
                }
            };
            let matched = spec.loop_xpath.select_nodes(&doc, spec.ignore_namespaces);
            if matched.is_empty() {
                if spec.outer {
                    picks.push(row_idx as u32);
                    extracted.push(null_row.clone());
                }
            } else {
                for node in matched {
                    picks.push(row_idx as u32);
                    extracted.push(extract_row(spec, node));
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
