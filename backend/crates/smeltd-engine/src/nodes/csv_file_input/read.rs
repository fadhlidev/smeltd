//! Running `csv_file_input`: opening the file, parsing it chunk by chunk,
//! typing the values and sending records on.

use std::path::Path;
use std::sync::Arc;

use arrow_array::{ArrayRef, BooleanArray, RecordBatch, RecordBatchOptions};
use arrow_csv::reader::{Decoder, Format as CsvFormat, ReaderBuilder};
use arrow_schema::{ArrowError, DataType, Field, Schema, SchemaRef};
use arrow_select::filter::filter_record_batch;
use opendal::{ErrorKind, Operator, services};
use smeltd_core::{Diagnostic, KeyPath, ValueType};

use super::{Checked, CsvFileInputConfig, check};
use crate::pipeline::{BATCH_ROWS, Node, NodeFuture, NodeIo, Rejection};
use crate::types::{self, Converter};

/// Runnable `csv_file_input`.
pub(super) struct Reader {
    /// Checked config.
    config: Checked,
    /// Bytes asked for per read.
    chunk: usize,
    /// Fields as parsed: every one text.
    raw: SchemaRef,
    /// Fields as sent: typed.
    output: SchemaRef,
    /// Per field, its conversion from text; `None` when it stays text.
    conversions: Vec<Option<Conversion>>,
}

/// How one field's text becomes its type.
struct Conversion {
    /// Prepared converter.
    converter: Converter,
    /// Mask, for messages about bad values.
    mask: Option<String>,
}

impl Reader {
    /// Checks `config` and prepares every conversion. `chunk` is the number
    /// of bytes read at a time (tests use tiny ones to split records).
    ///
    /// # Errors
    /// Config problems, pointed at the key at fault.
    pub(super) fn new(config: CsvFileInputConfig, chunk: usize) -> Result<Self, Diagnostic> {
        let config = check(config)?;
        let mut raw = Vec::with_capacity(config.fields.len());
        let mut output = Vec::with_capacity(config.fields.len());
        let mut conversions = Vec::with_capacity(config.fields.len());
        for (i, f) in config.fields.iter().enumerate() {
            raw.push(Field::new(&f.name, DataType::Utf8, true));
            output.push(types::field(&f.name, f.ty, f.scale));
            let plain = f.ty == ValueType::String && f.format == types::Format::default();
            conversions.push(if plain {
                None
            } else {
                let at = KeyPath::root().key("fields").index(i);
                let converter = Converter::new(&DataType::Utf8, f.ty, f.scale, &f.format)
                    .map_err(|d| d.under(&at))?;
                Some(Conversion {
                    converter,
                    mask: f.format.mask.clone(),
                })
            });
        }
        Ok(Self {
            config,
            chunk: chunk.max(1),
            raw: Arc::new(Schema::new(raw)),
            output: Arc::new(Schema::new(output)),
            conversions,
        })
    }

    /// A fresh incremental parser for the file.
    fn decoder(&self) -> Decoder {
        let format = CsvFormat::default()
            .with_header(self.config.header)
            .with_delimiter(self.config.delimiter)
            .with_quote(self.config.quote);
        ReaderBuilder::new(self.raw.clone())
            .with_format(format)
            .with_batch_size(BATCH_ROWS)
            .build_decoder()
    }

    /// Types the text values of `raw`. Returns the typed records that fit
    /// and one rejection per record that doesn't (first bad field), its
    /// message counting records from `first` (1-based, header not counted).
    ///
    /// # Errors
    /// A column that can't be converted at all, or Arrow refusing the batch.
    fn convert(
        &self,
        raw: &RecordBatch,
        first: u64,
    ) -> Result<(RecordBatch, Vec<Rejection>), Diagnostic> {
        let mut columns: Vec<ArrayRef> = Vec::with_capacity(self.conversions.len());
        let mut bad: Vec<Option<Rejection>> = Vec::new();
        for ((conv, array), f) in self
            .conversions
            .iter()
            .zip(raw.columns())
            .zip(&self.config.fields)
        {
            let Some(conv) = conv else {
                columns.push(array.clone());
                continue;
            };
            let (out, bad_values) = conv
                .converter
                .convert_lenient(array)
                .map_err(|d| d.with_detail(format!("field `{}`", f.name)))?;
            for b in bad_values {
                if bad.is_empty() {
                    bad.resize(raw.num_rows(), None);
                }
                bad[b.row].get_or_insert_with(|| {
                    let summary = b.to_diagnostic(conv.mask.as_deref()).summary;
                    let message = format!(
                        "{} (record {})",
                        summary.trim_end_matches('.'),
                        first + b.row as u64
                    );
                    Rejection::new(b.row, "bad_value", message).on_field(&f.name)
                });
            }
            columns.push(out);
        }
        let options = RecordBatchOptions::new().with_row_count(Some(raw.num_rows()));
        let typed = RecordBatch::try_new_with_options(self.output.clone(), columns, &options)
            .map_err(arrow_problem)?;
        if bad.is_empty() {
            return Ok((typed, Vec::new()));
        }
        let keep: BooleanArray = bad.iter().map(|b| Some(b.is_none())).collect();
        let typed = filter_record_batch(&typed, &keep).map_err(arrow_problem)?;
        Ok((typed, bad.into_iter().flatten().collect()))
    }

    /// Sends the records of one parsed batch: typed ones on, bad ones to
    /// the error link. `false` once nothing downstream listens.
    ///
    /// # Errors
    /// Bad values with no error link, or conversion failures.
    async fn emit(
        &self,
        raw: RecordBatch,
        io: &mut NodeIo,
        read: &mut u64,
    ) -> Result<bool, Diagnostic> {
        let (typed, rejected) = self.convert(&raw, *read + 1)?;
        *read += raw.num_rows() as u64;
        if !rejected.is_empty() && !io.output.reject(&raw, &rejected).await? {
            return Ok(false);
        }
        Ok(typed.num_rows() == 0 || io.output.send(typed).await)
    }
}

impl Node for Reader {
    /// Reads the file in chunks, parsing as bytes arrive and sending full
    /// batches as soon as they are parsed.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let file = &self.config.file;
            let path = io.vars.locate(file)?;
            let (op, name) = open(file, &path)?;
            let meta = op.stat(&name).await.map_err(|e| io_problem(file, &e))?;
            if meta.is_dir() {
                return Err(
                    Diagnostic::error(format!("\"{file}\" is a folder, not a file."))
                        .with_detail(path.display().to_string()),
                );
            }
            let len = meta.content_length();
            let reader = op.reader(&name).await.map_err(|e| io_problem(file, &e))?;
            let mut decoder = self.decoder();
            let mut read = 0;
            let mut offset = 0;
            while offset < len {
                let end = len.min(offset + self.chunk as u64);
                let bytes = reader
                    .read(offset..end)
                    .await
                    .map_err(|e| io_problem(file, &e))?
                    .to_bytes();
                offset = end;
                let mut rest = &bytes[..];
                while !rest.is_empty() {
                    let used = decoder.decode(rest).map_err(|e| parse_problem(file, &e))?;
                    rest = &rest[used..];
                    if decoder.capacity() == 0 {
                        let batch = decoder.flush().map_err(|e| parse_problem(file, &e))?;
                        if let Some(b) = batch
                            && !self.emit(b, &mut io, &mut read).await?
                        {
                            return Ok(());
                        }
                    }
                }
            }
            // An empty read ends the last record when the file has no final
            // line break; repeat until nothing is left.
            loop {
                decoder.decode(&[]).map_err(|e| parse_problem(file, &e))?;
                let Some(b) = decoder.flush().map_err(|e| parse_problem(file, &e))? else {
                    return Ok(());
                };
                if !self.emit(b, &mut io, &mut read).await? {
                    return Ok(());
                }
            }
        })
    }
}

/// A file-system operator rooted at the folder of `path`, and the file's
/// name inside it. Rooting at the folder keeps `..` in the name working.
///
/// # Errors
/// A path without a file name, or a folder that doesn't exist (checked
/// here because the file-system backend would create a missing root).
fn open(file: &str, path: &Path) -> Result<(Operator, String), Diagnostic> {
    let not_found = || {
        Diagnostic::error(format!("Can't find the file \"{file}\"."))
            .with_detail(path.display().to_string())
    };
    let (Some(dir), Some(name)) = (path.parent(), path.file_name().and_then(|n| n.to_str())) else {
        return Err(not_found());
    };
    if !dir.is_dir() {
        return Err(not_found());
    }
    let root = dir.to_str().ok_or_else(not_found)?;
    let op = Operator::new(services::Fs::default().root(root)).map_err(|e| io_problem(file, &e))?;
    Ok((op, name.to_owned()))
}

/// User-facing form of a storage error on `file`.
pub(super) fn io_problem(file: &str, e: &opendal::Error) -> Diagnostic {
    let summary = match e.kind() {
        ErrorKind::NotFound => format!("Can't find the file \"{file}\"."),
        ErrorKind::PermissionDenied => format!("Not allowed to read \"{file}\"."),
        ErrorKind::IsADirectory => format!("\"{file}\" is a folder, not a file."),
        _ => format!("Can't read \"{file}\"."),
    };
    Diagnostic::error(summary).with_detail(e.to_string())
}

/// User-facing form of a parse error in `file`.
fn parse_problem(file: &str, e: &ArrowError) -> Diagnostic {
    let detail = e.to_string();
    let summary = if detail.contains("incorrect number of fields") {
        format!("A record in \"{file}\" has the wrong number of values.")
    } else {
        format!("\"{file}\" can't be read as CSV.")
    };
    Diagnostic::error(summary).with_detail(detail)
}

/// Wraps an Arrow error (a bug: layouts are built to match).
fn arrow_problem(e: ArrowError) -> Diagnostic {
    Diagnostic::error("The records could not be typed.").with_detail(e.to_string())
}
