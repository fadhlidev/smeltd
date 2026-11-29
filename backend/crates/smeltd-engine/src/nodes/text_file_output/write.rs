//! Runtime of `text_file_output`: turns batches into delimited text with
//! arrow-csv and hands the text to the shared file sink.

use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch, StringArray};
use arrow_csv::writer::{QuoteStyle, Terminator, WriterBuilder};
use arrow_schema::{DataType, Field, Schema};
use smeltd_core::Diagnostic;

use super::{Checked, LineEnd};
use crate::nodes::file_write::{self, Plan, WriteOptions};
use crate::nodes::plan_cache::PlanCache;
use crate::pipeline::{Node, NodeFuture, NodeIo};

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

    /// arrow-csv settings; `header` decides whether the header goes out.
    fn builder(&self, header: bool) -> WriterBuilder {
        let c = &self.config;
        WriterBuilder::new()
            .with_header(header)
            .with_delimiter(c.delimiter)
            .with_quote(c.quote)
            .with_double_quote(true)
            .with_null(c.null.clone())
            .with_quote_style(if c.quote_all {
                QuoteStyle::Always
            } else {
                QuoteStyle::Necessary
            })
            .with_line_terminator(match c.line_end {
                LineEnd::Lf => Terminator::Any(b'\n'),
                LineEnd::Crlf => Terminator::CRLF,
            })
    }

    /// Text of `batch` (with the header when `header`) in `buf`, cleared first.
    fn render(
        &self,
        batch: &RecordBatch,
        header: bool,
        buf: &mut Vec<u8>,
    ) -> Result<(), Diagnostic> {
        buf.clear();
        // Built per batch: cheap next to the formatting arrow-csv already
        // sets up per batch, and it keeps the text in our reused buffer.
        let mut w = self.builder(header).build(&mut *buf);
        w.write(batch).map_err(|e| {
            Diagnostic::error(format!("Can't write records to \"{}\".", self.config.file))
                .with_detail(e.to_string())
        })
    }

    /// An empty batch whose fields are the configured names, so a file
    /// without records still gets its header.
    fn header_only(&self) -> Option<RecordBatch> {
        let fields = self.config.fields.as_ref()?;
        let schema = Schema::new(
            fields
                .iter()
                .map(|f| Field::new(&f.name, DataType::Utf8, true))
                .collect::<Vec<_>>(),
        );
        let columns = fields
            .iter()
            .map(|_| Arc::new(StringArray::from(Vec::<&str>::new())) as ArrayRef)
            .collect();
        RecordBatch::try_new(Arc::new(schema), columns).ok()
    }
}

impl Node for Writer {
    /// Writes every incoming batch, forwarding it unchanged, and moves the
    /// file into place at the end.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let c = &self.config;
            let place = io.vars.place(&c.file, c.storage.as_ref())?;
            let options = WriteOptions {
                charset: c.charset,
                gzip: c.gzip,
                append: c.append,
            };
            let (mut sink, fresh) = file_write::create(&c.file, &place, options).await?;
            let mut header = c.header && fresh;
            let mut plans: PlanCache<Plan> = PlanCache::default();
            let mut buf = Vec::with_capacity(64 * 1024);
            let mut forward = true;
            while let Some(batch) = io.input.recv().await {
                let plan = plans.get(&batch.schema(), |s| Plan::new(c.fields.as_deref(), s))?;
                let out = plan.apply(&batch)?;
                self.render(&out, header, &mut buf)?;
                header = false;
                sink.write(as_text(&buf)?).await?;
                if forward {
                    forward = io.output.send(batch).await;
                }
            }
            if header && let Some(empty) = self.header_only() {
                self.render(&empty, true, &mut buf)?;
                sink.write(as_text(&buf)?).await?;
            }
            sink.finish().await
        })
    }
}

/// arrow-csv output as text (it only ever writes UTF-8).
fn as_text(buf: &[u8]) -> Result<&str, Diagnostic> {
    std::str::from_utf8(buf).map_err(|e| {
        Diagnostic::error("Formatted records aren't valid text.").with_detail(e.to_string())
    })
}
