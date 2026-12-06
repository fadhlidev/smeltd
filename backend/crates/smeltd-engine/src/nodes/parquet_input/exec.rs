//! Streaming Parquet reader for [`super::ParquetInput`].

use std::ops::Range;
use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch, StringArray};
use arrow_cast::cast;
use arrow_schema::{Field, Schema, SchemaRef};
use bytes::Bytes;
use futures_util::future::BoxFuture;
use futures_util::{FutureExt as _, TryStreamExt as _};
use opendal::{Operator, Reader as OdReader, services};
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::ArrowReaderOptions;
use parquet::arrow::async_reader::{AsyncFileReader, ParquetRecordBatchStreamBuilder};
use parquet::errors::{ParquetError, Result as ParquetResult};
use parquet::file::metadata::{ParquetMetaData, ParquetMetaDataReader};
use smeltd_core::{Diagnostic, KeyPath};

use super::{Checked, CheckedField};
use crate::nodes::file_read::{self, arrow_problem};
use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::types;
use crate::vfs::Place;

/// Runnable `parquet_input` node.
pub(super) struct Reader {
    /// Validated configuration.
    spec: Checked,
}

impl Reader {
    /// Creates a Parquet reader for `spec`.
    pub(super) fn new(spec: Checked) -> Self {
        Self { spec }
    }
}

impl Node for Reader {
    /// Resolves matching Parquet files and streams their record batches downstream.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let place = io.vars.place(&self.spec.file, self.spec.storage.as_ref())?;
            let files = file_read::find(&self.spec.file, &place).await?;
            for item in files {
                if !read_one(&self.spec, &item, &mut io).await? {
                    break;
                }
            }
            Ok(())
        })
    }
}

/// Streams one Parquet file (`place`) into `io.output`. Returns `false` if
/// downstream closed early.
async fn read_one(spec: &Checked, place: &Place, io: &mut NodeIo) -> Result<bool, Diagnostic> {
    let shown = place.shown();
    let reader = open_reader(&spec.file, place).await?;
    let mut builder = ParquetRecordBatchStreamBuilder::new(reader)
        .await
        .map_err(|e| parquet_problem(&shown, &e))?
        .with_batch_size(spec.batch_size);

    let parquet_schema = builder.schema().clone();
    let plan = match &spec.fields {
        Some(fields) => {
            let mut roots = Vec::with_capacity(fields.len());
            let mut unique_roots = Vec::with_capacity(fields.len());
            for (i, f) in fields.iter().enumerate() {
                let idx = parquet_schema.index_of(&f.source).map_err(|_| {
                    Diagnostic::error(format!(
                        "Column \"{}\" was not found in \"{shown}\".",
                        f.source
                    ))
                    .at_path(KeyPath::root().key("fields").index(i).key("source"))
                })?;
                if !unique_roots.contains(&idx) {
                    unique_roots.push(idx);
                }
                roots.push(idx);
            }
            unique_roots.sort_unstable();
            let mask =
                ProjectionMask::roots(builder.parquet_schema(), unique_roots.iter().copied());
            builder = builder.with_projection(mask);
            // Map each requested field to its column index in the projected batch.
            let projected_indices: Vec<usize> = roots
                .into_iter()
                .map(|orig| {
                    unique_roots
                        .binary_search(&orig)
                        .expect("requested column is in projection")
                })
                .collect();
            Some((projected_indices, fields.as_slice()))
        }
        None => None,
    };

    if let Some(ref fname) = spec.file_name_field
        && plan.is_none()
        && parquet_schema.field_with_name(fname).is_ok()
    {
        return Err(Diagnostic::error(format!(
            "\"{shown}\" already has a column named \"{fname}\"; pick another \"file_name_field\"."
        ))
        .at_path(KeyPath::root().key("file_name_field")));
    }

    let mut stream = builder.build().map_err(|e| parquet_problem(&shown, &e))?;
    let mut out_schema: Option<SchemaRef> = None;

    while let Some(batch) = stream
        .try_next()
        .await
        .map_err(|e| parquet_problem(&shown, &e))?
    {
        let out = shape_batch(
            &shown,
            batch,
            plan.as_ref(),
            spec.file_name_field.as_deref(),
            &mut out_schema,
        )?;
        if !io.output.send(out).await {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Applies optional column selection/renaming/casting and `file_name_field` to a batch.
fn shape_batch(
    shown: &str,
    batch: RecordBatch,
    plan: Option<&(Vec<usize>, &[CheckedField])>,
    file_name_field: Option<&str>,
    cached_schema: &mut Option<SchemaRef>,
) -> Result<RecordBatch, Diagnostic> {
    if plan.is_none() && file_name_field.is_none() {
        return Ok(batch);
    }

    let num_rows = batch.num_rows();
    let (mut fields, mut columns): (Vec<Field>, Vec<ArrayRef>) = match plan {
        Some((indices, specs)) => {
            let mut fs = Vec::with_capacity(specs.len() + usize::from(file_name_field.is_some()));
            let mut cs = Vec::with_capacity(specs.len() + usize::from(file_name_field.is_some()));
            for (&col_idx, spec) in indices.iter().zip(*specs) {
                let col = batch.column(col_idx);
                let src_field = batch.schema().field(col_idx).clone();
                if let Some(target_ty) = spec.value_type {
                    let target_field = types::field(&spec.name, target_ty, spec.scale);
                    let casted = if col.data_type() == target_field.data_type() {
                        col.clone()
                    } else {
                        cast(col, target_field.data_type()).map_err(|e| {
                            Diagnostic::error(format!(
                                "Could not convert column \"{}\" in \"{shown}\" to {}.",
                                spec.source,
                                types::describe(target_ty)
                            ))
                            .with_detail(e.to_string())
                        })?
                    };
                    fs.push(target_field);
                    cs.push(casted);
                } else {
                    fs.push(src_field.with_name(&spec.name));
                    cs.push(col.clone());
                }
            }
            (fs, cs)
        }
        None => {
            let fs = batch
                .schema()
                .fields()
                .iter()
                .map(|f| f.as_ref().clone())
                .collect();
            let cs = batch.columns().to_vec();
            (fs, cs)
        }
    };

    if let Some(name) = file_name_field {
        fields.push(Field::new(name, arrow_schema::DataType::Utf8, false));
        columns.push(Arc::new(StringArray::from(vec![shown; num_rows])) as ArrayRef);
    }

    let schema = cached_schema
        .get_or_insert_with(|| Arc::new(Schema::new(fields)))
        .clone();
    RecordBatch::try_new(schema, columns).map_err(arrow_problem)
}

/// Opens `place` as an [`AsyncFileReader`] supporting ranged reads.
async fn open_reader(file: &str, place: &Place) -> Result<Box<dyn AsyncFileReader>, Diagnostic> {
    match place {
        Place::Local(path) => {
            if path.is_dir() {
                return Err(
                    Diagnostic::error(format!("\"{file}\" is a folder, not a file."))
                        .with_detail(path.display().to_string()),
                );
            }
            let (Some(dir), Some(name)) =
                (path.parent(), path.file_name().and_then(|n| n.to_str()))
            else {
                return Err(
                    Diagnostic::error(format!("\"{file}\" does not name a file."))
                        .with_detail(path.display().to_string()),
                );
            };
            let root = dir.to_str().ok_or_else(|| {
                Diagnostic::error(format!("\"{file}\" path is not valid UTF-8."))
                    .with_detail(path.display().to_string())
            })?;
            let op = Operator::new(services::Fs::default().root(root))
                .map_err(|e| od_problem(file, &e))?;
            open_opendal(file, op, name).await
        }
        Place::Remote { url, storage } => {
            let op = crate::vfs::operator(file, url, storage.as_deref())?;
            open_opendal(file, op, &url.name).await
        }
        Place::Entry { .. } => {
            let mut raw = file_read::open_raw(file, place, file_read::CHUNK_BYTES).await?;
            let mut buf = Vec::new();
            while let Some(chunk) = raw.next().await? {
                buf.extend_from_slice(&chunk.to_bytes());
            }
            Ok(Box::new(BytesReader(Bytes::from(buf))))
        }
    }
}

/// Opens a ranged [`OpendalReader`] on `op` for `name`.
async fn open_opendal(
    file: &str,
    op: Operator,
    name: &str,
) -> Result<Box<dyn AsyncFileReader>, Diagnostic> {
    let meta = op.stat(name).await.map_err(|e| od_problem(file, &e))?;
    if !meta.is_file() {
        return Err(Diagnostic::error(format!("\"{file}\" is not a file.")));
    }
    let size = meta.content_length();
    let reader = op.reader(name).await.map_err(|e| od_problem(file, &e))?;
    Ok(Box::new(OpendalReader { reader, size }))
}

/// [`AsyncFileReader`] backed by an `opendal::Reader` for ranged reads.
struct OpendalReader {
    /// OpenDAL ranged reader.
    reader: OdReader,
    /// Total file size in bytes.
    size: u64,
}

impl AsyncFileReader for OpendalReader {
    /// Reads the byte range `range` from storage.
    fn get_bytes(&mut self, range: Range<u64>) -> BoxFuture<'_, ParquetResult<Bytes>> {
        async move {
            let buf = self
                .reader
                .read(range)
                .await
                .map_err(|e| ParquetError::External(Box::new(e)))?;
            Ok(buf.to_bytes())
        }
        .boxed()
    }

    /// Loads Parquet footer metadata using `self.size`.
    fn get_metadata<'a>(
        &'a mut self,
        options: Option<&'a ArrowReaderOptions>,
    ) -> BoxFuture<'a, ParquetResult<Arc<ParquetMetaData>>> {
        let size = self.size;
        async move {
            let metadata = ParquetMetaDataReader::new()
                .with_arrow_reader_options(options)
                .load_and_finish(self, size)
                .await?;
            Ok(Arc::new(metadata))
        }
        .boxed()
    }
}

/// [`AsyncFileReader`] backed by an in-memory [`Bytes`] buffer (used for zip entries).
struct BytesReader(Bytes);

impl AsyncFileReader for BytesReader {
    /// Slices `range` out of the in-memory buffer.
    fn get_bytes(&mut self, range: Range<u64>) -> BoxFuture<'_, ParquetResult<Bytes>> {
        let slice = self.0.slice(range.start as usize..range.end as usize);
        async move { Ok(slice) }.boxed()
    }

    /// Loads Parquet footer metadata from the in-memory buffer.
    fn get_metadata<'a>(
        &'a mut self,
        options: Option<&'a ArrowReaderOptions>,
    ) -> BoxFuture<'a, ParquetResult<Arc<ParquetMetaData>>> {
        let size = self.0.len() as u64;
        async move {
            let metadata = ParquetMetaDataReader::new()
                .with_arrow_reader_options(options)
                .load_and_finish(self, size)
                .await?;
            Ok(Arc::new(metadata))
        }
        .boxed()
    }
}

/// Maps an OpenDAL error to a user-facing diagnostic.
fn od_problem(file: &str, e: &opendal::Error) -> Diagnostic {
    let summary = match e.kind() {
        opendal::ErrorKind::NotFound => format!("File \"{file}\" was not found."),
        opendal::ErrorKind::PermissionDenied => format!("Permission denied reading \"{file}\"."),
        _ => format!("Could not read \"{file}\"."),
    };
    Diagnostic::error(summary).with_detail(e.to_string())
}

/// Maps a Parquet decoding error to a user-facing diagnostic.
fn parquet_problem(file: &str, e: &ParquetError) -> Diagnostic {
    Diagnostic::error(format!("\"{file}\" can't be read as Parquet.")).with_detail(e.to_string())
}
