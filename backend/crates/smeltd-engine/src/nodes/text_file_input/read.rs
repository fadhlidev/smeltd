//! Running `text_file_input`: finding the files, unpacking and parsing
//! them chunk by chunk, typing the values and sending records on.

use arrow_array::RecordBatch;
use arrow_csv::reader::{Decoder, Format as CsvFormat, ReaderBuilder};
use smeltd_core::Diagnostic;

use super::fixed::FixedCutter;
use super::unpack::Unpack;
use super::{Checked, Layout, TextFileInputConfig, check};
use crate::nodes::file_read::{self, Typing};
use crate::pipeline::{BATCH_ROWS, Node, NodeFuture, NodeIo};
use crate::vfs::Place;

/// Runnable `text_file_input`.
pub(super) struct Reader {
    /// Checked config.
    config: Checked,
    /// Bytes asked for per read.
    chunk: usize,
    /// Typing of the parsed text.
    typing: Typing,
}

/// Parser of one file's text into all-text batches.
enum Parser {
    /// Delimited records (boxed: the decoder is large).
    Delimited(Box<Decoder>),
    /// Fixed-width records.
    Fixed(FixedCutter),
}

impl Parser {
    /// Parses `text`, appending each full batch to `out`; `last` ends the
    /// text, flushing whatever is left.
    ///
    /// # Errors
    /// Text that can't be parsed (`file` names it).
    fn feed(
        &mut self,
        file: &str,
        text: &str,
        last: bool,
        out: &mut Vec<RecordBatch>,
    ) -> Result<(), Diagnostic> {
        let problem = |e| file_read::parse_problem(file, &e, "delimited text");
        match self {
            Self::Fixed(cutter) => {
                cutter.feed(text, out)?;
                if last {
                    cutter.finish(out)?;
                }
            }
            Self::Delimited(decoder) => {
                let mut rest = text.as_bytes();
                while !rest.is_empty() {
                    let used = decoder.decode(rest).map_err(problem)?;
                    rest = &rest[used..];
                    if decoder.capacity() == 0
                        && let Some(b) = decoder.flush().map_err(problem)?
                    {
                        out.push(b);
                    }
                }
                // An empty read ends the last record when the text has no
                // final line break; repeat until nothing is left.
                if last {
                    loop {
                        decoder.decode(&[]).map_err(problem)?;
                        let Some(b) = decoder.flush().map_err(problem)? else {
                            break;
                        };
                        out.push(b);
                    }
                }
            }
        }
        Ok(())
    }
}

impl Reader {
    /// Checks `config` and prepares every conversion. `chunk` is the number
    /// of bytes read at a time (tests use tiny ones to split records).
    ///
    /// # Errors
    /// Config problems, pointed at the key at fault.
    pub(super) fn new(config: TextFileInputConfig, chunk: usize) -> Result<Self, Diagnostic> {
        let config = check(config)?;
        let typing = Typing::new(&config.fields, config.file_name_field.as_deref())?;
        Ok(Self {
            config,
            chunk,
            typing,
        })
    }

    /// A fresh parser for one file.
    fn parser(&self) -> Parser {
        match &self.config.layout {
            Layout::Fixed(widths) => Parser::Fixed(FixedCutter::new(
                widths.clone(),
                self.typing.raw_schema(),
                self.config.header,
            )),
            Layout::Delimited { delimiter, quote } => {
                let format = CsvFormat::default()
                    .with_header(self.config.header)
                    .with_delimiter(*delimiter)
                    .with_quote(*quote);
                Parser::Delimited(Box::new(
                    ReaderBuilder::new(self.typing.raw_schema())
                        .with_format(format)
                        .with_batch_size(BATCH_ROWS)
                        .build_decoder(),
                ))
            }
        }
    }

    /// Reads one file, sending its records. `false` once nothing
    /// downstream listens.
    ///
    /// # Errors
    /// The file can't be read or parsed, or a bad value with no error link.
    async fn read_file(&self, place: &Place, io: &mut NodeIo) -> Result<bool, Diagnostic> {
        let shown = place.shown();
        let mut chunks = file_read::open(&shown, place, self.chunk).await?;
        // A `.gz` name is already decompressed by `open`.
        let gzip = self.config.gzip && !file_read::is_gzip(place);
        let mut unpack = Unpack::new(shown.clone(), self.config.encoding, gzip);
        let mut parser = self.parser();
        let origin = self.typing.origin(shown);
        let mut batches = Vec::new();
        let mut read = 0;
        loop {
            let bytes = chunks.next().await?;
            let last = bytes.is_none();
            let bytes = bytes.map(|b| b.to_bytes()).unwrap_or_default();
            let text = unpack.push(&bytes, last)?;
            parser.feed(origin.name(), text, last, &mut batches)?;
            for b in batches.drain(..) {
                if !self.typing.emit(b, io, &mut read, Some(&origin)).await? {
                    return Ok(false);
                }
            }
            if last {
                return Ok(true);
            }
        }
    }
}

impl Node for Reader {
    /// Reads every file named by `file` in turn.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let file = &self.config.file;
            let place = io.vars.place(file, self.config.storage.as_ref())?;
            for p in file_read::find_files(file, &place).await? {
                if !self.read_file(&p, &mut io).await? {
                    break;
                }
            }
            Ok(())
        })
    }
}
