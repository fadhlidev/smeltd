//! Running `csv_file_input`: opening the file, parsing it chunk by chunk,
//! typing the values and sending records on.

use arrow_csv::reader::{Decoder, Format as CsvFormat, ReaderBuilder};
use smeltd_core::Diagnostic;

use super::{Checked, CsvFileInputConfig, check};
use crate::nodes::file_read::{self, Typing};
use crate::pipeline::{BATCH_ROWS, Node, NodeFuture, NodeIo};

/// Runnable `csv_file_input`.
pub(super) struct Reader {
    /// Checked config.
    config: Checked,
    /// Bytes asked for per read.
    chunk: usize,
    /// Typing of the parsed text.
    typing: Typing,
}

impl Reader {
    /// Checks `config` and prepares every conversion. `chunk` is the number
    /// of bytes read at a time (tests use tiny ones to split records).
    ///
    /// # Errors
    /// Config problems, pointed at the key at fault.
    pub(super) fn new(config: CsvFileInputConfig, chunk: usize) -> Result<Self, Diagnostic> {
        let config = check(config)?;
        let typing = Typing::new(&config.fields, None)?;
        Ok(Self {
            config,
            chunk,
            typing,
        })
    }

    /// A fresh incremental parser for the file.
    fn decoder(&self) -> Decoder {
        let format = CsvFormat::default()
            .with_header(self.config.header)
            .with_delimiter(self.config.delimiter)
            .with_quote(self.config.quote);
        ReaderBuilder::new(self.typing.raw_schema())
            .with_format(format)
            .with_batch_size(BATCH_ROWS)
            .build_decoder()
    }
}

impl Node for Reader {
    /// Reads the file in chunks, parsing as bytes arrive and sending full
    /// batches as soon as they are parsed.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let file = &self.config.file;
            let place = io.vars.place(file, self.config.storage.as_ref())?;
            let mut chunks = file_read::open(file, &place, self.chunk).await?;
            let mut decoder = self.decoder();
            let mut read = 0;
            while let Some(bytes) = chunks.next().await? {
                let bytes = bytes.to_bytes();
                let mut rest = &bytes[..];
                while !rest.is_empty() {
                    let used = decoder
                        .decode(rest)
                        .map_err(|e| file_read::parse_problem(file, &e, "CSV"))?;
                    rest = &rest[used..];
                    if decoder.capacity() == 0 {
                        let batch = decoder
                            .flush()
                            .map_err(|e| file_read::parse_problem(file, &e, "CSV"))?;
                        if let Some(b) = batch
                            && !self.typing.emit(b, &mut io, &mut read, None).await?
                        {
                            return Ok(());
                        }
                    }
                }
            }
            // An empty read ends the last record when the file has no final
            // line break; repeat until nothing is left.
            loop {
                decoder
                    .decode(&[])
                    .map_err(|e| file_read::parse_problem(file, &e, "CSV"))?;
                let Some(b) = decoder
                    .flush()
                    .map_err(|e| file_read::parse_problem(file, &e, "CSV"))?
                else {
                    return Ok(());
                };
                if !self.typing.emit(b, &mut io, &mut read, None).await? {
                    return Ok(());
                }
            }
        })
    }
}
