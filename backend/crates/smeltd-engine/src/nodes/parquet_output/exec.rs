//! Streaming Parquet writer for [`super::ParquetOutput`].

use std::fmt;
use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::{Field, Schema, SchemaRef};
use bytes::Bytes;
use futures_util::FutureExt as _;
use futures_util::future::BoxFuture;
use parquet::arrow::AsyncArrowWriter;
use parquet::arrow::async_writer::AsyncFileWriter;
use parquet::errors::{ParquetError, Result as ParquetResult};
use parquet::file::properties::WriterProperties;
use smeltd_core::{Diagnostic, KeyPath};

use super::Checked;
use crate::nodes::file_read::arrow_problem;
use crate::nodes::file_write::{self, Charset, Sink, WriteOptions};
use crate::nodes::plan_cache::PlanCache;
use crate::pipeline::{Node, NodeFuture, NodeIo};

/// Runnable `parquet_output` node.
pub(super) struct Writer {
    /// Validated configuration.
    spec: Checked,
}

impl Writer {
    /// Creates a Parquet writer for `spec`.
    pub(super) fn new(spec: Checked) -> Self {
        Self { spec }
    }
}

/// Wrapper turning a [`Diagnostic`] into a `std::error::Error` for `ParquetError::External`.
#[derive(Debug)]
struct DiagError(Diagnostic);

impl fmt::Display for DiagError {
    /// Formats the diagnostic summary.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0.summary)
    }
}

impl std::error::Error for DiagError {}

/// Bridges [`file_write::Sink`] to [`AsyncFileWriter`] for streaming Parquet output.
struct SinkWriter {
    /// Active sink; taken and finalized inside `complete`.
    sink: Option<Sink>,
}

impl AsyncFileWriter for SinkWriter {
    /// Writes encoded Parquet bytes to the underlying sink.
    fn write(&mut self, bs: Bytes) -> BoxFuture<'_, ParquetResult<()>> {
        async move {
            let sink = self
                .sink
                .as_mut()
                .ok_or_else(|| ParquetError::General("Parquet sink already closed".to_owned()))?;
            sink.write_bytes(bs.to_vec())
                .await
                .map_err(|d| ParquetError::External(Box::new(DiagError(d))))
        }
        .boxed()
    }

    /// Commits and closes the underlying sink.
    fn complete(&mut self) -> BoxFuture<'_, ParquetResult<()>> {
        async move {
            if let Some(sink) = self.sink.take() {
                sink.finish()
                    .await
                    .map_err(|d| ParquetError::External(Box::new(DiagError(d))))?;
            }
            Ok(())
        }
        .boxed()
    }
}

/// Cached per-schema column projection indices and renamed output schema.
struct Projection {
    /// Column indices in the incoming batch.
    indices: Vec<usize>,
    /// Target Arrow schema written to Parquet.
    schema: SchemaRef,
}

impl Node for Writer {
    /// Streams incoming batches into the Parquet file and passes them downstream.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let place = io.vars.place(&self.spec.file, self.spec.storage.as_ref())?;
            let (sink, _) = file_write::create(
                &self.spec.file,
                &place,
                WriteOptions {
                    charset: Charset::Utf8,
                    gzip: false,
                    append: false,
                },
            )
            .await?;

            let props = WriterProperties::builder()
                .set_compression(self.spec.compression.into_parquet())
                .set_max_row_group_row_count(Some(self.spec.row_group_size))
                .build();

            let mut pending_sink = Some(sink);
            let mut writer: Option<AsyncArrowWriter<SinkWriter>> = None;
            let mut plans: PlanCache<Projection> = PlanCache::default();

            while let Some(batch) = io.input.recv().await {
                let to_write = match &self.spec.fields {
                    Some(fields) => {
                        let proj = plans.get(batch.schema_ref(), |schema| {
                            build_projection(schema, fields)
                        })?;
                        let cols: Vec<ArrayRef> = proj
                            .indices
                            .iter()
                            .map(|&i| batch.column(i).clone())
                            .collect();
                        RecordBatch::try_new(proj.schema.clone(), cols).map_err(arrow_problem)?
                    }
                    None => batch.clone(),
                };

                if writer.is_none() {
                    let s = pending_sink
                        .take()
                        .expect("sink is available before writer is initialized");
                    writer = Some(
                        AsyncArrowWriter::try_new(
                            SinkWriter { sink: Some(s) },
                            to_write.schema(),
                            Some(props.clone()),
                        )
                        .map_err(|e| write_problem(&self.spec.file, e))?,
                    );
                }

                if to_write.num_rows() > 0
                    && let Some(ref mut w) = writer
                {
                    w.write(&to_write)
                        .await
                        .map_err(|e| write_problem(&self.spec.file, e))?;
                }

                if !io.output.send(batch).await {
                    break;
                }
            }

            // Ensure a valid 0-row Parquet file even when upstream closed with zero batches.
            let w = match writer {
                Some(w) => w,
                None => {
                    let s = pending_sink.take().expect("sink still open");
                    let empty = Arc::new(Schema::empty());
                    AsyncArrowWriter::try_new(SinkWriter { sink: Some(s) }, empty, Some(props))
                        .map_err(|e| write_problem(&self.spec.file, e))?
                }
            };
            w.close()
                .await
                .map_err(|e| write_problem(&self.spec.file, e))?;
            Ok(())
        })
    }
}

/// Resolves `fields` against `schema` into a [`Projection`].
fn build_projection(
    schema: &Schema,
    fields: &[(String, String)],
) -> Result<Projection, Diagnostic> {
    let mut indices = Vec::with_capacity(fields.len());
    let mut out_fields = Vec::with_capacity(fields.len());
    for (i, (src, dst)) in fields.iter().enumerate() {
        let idx = schema.index_of(src).map_err(|_| {
            Diagnostic::error(format!(
                "Field \"{src}\" was not found in the incoming records."
            ))
            .at_path(KeyPath::root().key("fields").index(i).key("name"))
        })?;
        indices.push(idx);
        out_fields.push(Field::clone(schema.field(idx)).with_name(dst));
    }
    Ok(Projection {
        indices,
        schema: Arc::new(Schema::new(out_fields)),
    })
}

/// Converts a Parquet write error back into a [`Diagnostic`], unwrapping `DiagError` when present.
fn write_problem(file: &str, e: ParquetError) -> Diagnostic {
    if let ParquetError::External(ref inner) = e
        && let Some(d) = inner.downcast_ref::<DiagError>()
    {
        return d.0.clone();
    }
    Diagnostic::error(format!("Could not write Parquet file \"{file}\"."))
        .with_detail(e.to_string())
}
