//! Runtime of `excel_output`: fills the workbook batch by batch and saves
//! it when the input ends.

use rust_xlsxwriter::Format;
use smeltd_core::Diagnostic;

use super::book::Book;
use super::cells::{Formats, Kind, too_wide};
use super::{Checked, MAX_COLUMNS};
use crate::nodes::file_read;
use crate::nodes::file_write::{self, Charset, Plan, WriteOptions};
use crate::nodes::plan_cache::PlanCache;
use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::vfs::Place;

/// The running node.
pub(super) struct Writer {
    /// Checked config.
    config: Checked,
}

impl Writer {
    /// A writer for a checked config.
    pub(super) fn new(config: Checked) -> Self {
        Self { config }
    }
}

/// Field selection and cell kinds for one set of incoming fields.
struct Layout {
    /// Which fields go out, under which name.
    plan: Plan,
    /// Cell kind of each written field.
    kinds: Vec<Kind>,
}

impl Layout {
    /// Binds the config's fields to `schema`.
    fn new(c: &Checked, schema: &arrow_schema::SchemaRef) -> Result<Self, Diagnostic> {
        let plan = Plan::new(c.fields.as_deref(), schema)?;
        let schema = plan.schema();
        if schema.fields().len() > MAX_COLUMNS {
            return Err(too_wide(schema.fields().len()));
        }
        let kinds = Kind::all(schema);
        Ok(Self { plan, kinds })
    }
}

impl Node for Writer {
    /// Writes every incoming batch into the workbook and forwards it, then
    /// saves the workbook and moves the file into place.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let c = &self.config;
            let place = io.vars.place(&c.file, c.storage.as_ref())?;
            let mut book = open(c, &place).await?;
            let formats = Formats {
                date: Format::new().set_num_format(&c.date_format),
                timestamp: Format::new().set_num_format(&c.timestamp_format),
            };
            let mut header_due = c.header && book.is_empty();
            let mut layouts: PlanCache<Layout> = PlanCache::default();
            let mut forward = true;
            while let Some(batch) = io.input.recv().await {
                let layout = layouts.get(&batch.schema(), |s| Layout::new(c, s))?;
                let out = layout.plan.apply(&batch)?;
                if header_due {
                    book.header(out.schema().fields().iter().map(|f| f.name().as_str()))?;
                    header_due = false;
                }
                book.write(&out, &layout.kinds, &formats)?;
                if forward {
                    forward = io.output.send(batch).await;
                }
            }
            if header_due && let Some(fields) = &c.fields {
                book.header(fields.iter().map(|f| f.key()))?;
            }
            save(book, c, &place).await
        })
    }
}

/// The workbook to fill: the existing one when appending to a file that
/// is there, else a fresh one.
async fn open(c: &Checked, place: &Place) -> Result<Book, Diagnostic> {
    if !(c.append && file_read::exists(&c.file, place).await?) {
        return Book::new(&c.sheet, &c.file);
    }
    let shown = place.shown();
    let mut chunks = file_read::open(&shown, place, file_read::CHUNK_BYTES).await?;
    let mut bytes = Vec::new();
    while let Some(b) = chunks.next().await? {
        bytes.extend_from_slice(&b.to_vec());
    }
    let (sheet, file) = (c.sheet.clone(), c.file.clone());
    // Parsing a workbook is CPU work; keep it off the async workers.
    tokio::task::spawn_blocking(move || Book::reopen(&bytes, &sheet, &file))
        .await
        .map_err(|e| stopped(&c.file, &e))?
}

/// Assembles the xlsx bytes at the configured compression and writes them
/// to `place`.
async fn save(book: Book, c: &Checked, place: &Place) -> Result<(), Diagnostic> {
    let (file, level) = (c.file.as_str(), c.compression_level);
    let bytes = tokio::task::spawn_blocking(move || book.save(level))
        .await
        .map_err(|e| stopped(file, &e))??;
    let options = WriteOptions {
        charset: Charset::Utf8,
        gzip: false,
        append: false,
    };
    let (mut sink, _) = file_write::create(file, place, options).await?;
    sink.write_bytes(bytes).await?;
    sink.finish().await
}

/// A blocking task that died (panicked or was cancelled).
fn stopped(file: &str, e: &tokio::task::JoinError) -> Diagnostic {
    Diagnostic::error(format!("Writing \"{file}\" stopped unexpectedly."))
        .with_detail(e.to_string())
}
