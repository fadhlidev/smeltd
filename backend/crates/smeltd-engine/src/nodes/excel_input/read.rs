//! Running `excel_input`: loading each workbook, picking its sheets, and
//! sending their rows on as typed records.

use std::io::Cursor;

use calamine::{Data, Range, Reader as _, open_workbook_auto_from_rs};
use smeltd_core::{Diagnostic, KeyPath};
use smeltd_spec::suggest;

use super::Checked;
use super::cells::Cells;
use crate::nodes::file_read::{self, Origin};
use crate::pipeline::{BATCH_ROWS, Node, NodeFuture, NodeIo, Rejection};
use crate::vfs::Place;

/// Runnable `excel_input`.
pub(super) struct Reader {
    /// Checked config.
    config: Checked,
}

impl Reader {
    /// A reader for a checked config.
    pub(super) fn new(config: Checked) -> Self {
        Self { config }
    }

    /// Reads one workbook and sends the records of its sheets. `false`
    /// once nothing downstream listens.
    ///
    /// # Errors
    /// The file can't be read or isn't a workbook, a sheet is missing, or
    /// a bad record with no error link.
    async fn read_file(&self, place: &Place, io: &mut NodeIo) -> Result<bool, Diagnostic> {
        let shown = place.shown();
        let mut chunks = file_read::open(&shown, place, file_read::CHUNK_BYTES).await?;
        let mut bytes = Vec::new();
        while let Some(b) = chunks.next().await? {
            bytes.extend_from_slice(&b.to_bytes());
        }
        let wanted = self.config.sheets.clone();
        let name = shown.clone();
        // Decompressing and parsing a workbook is CPU work that can take a
        // while; keep it off the async workers.
        let sheets = tokio::task::spawn_blocking(move || load(&bytes, &wanted, &name))
            .await
            .map_err(|e| {
                Diagnostic::error(format!("Reading \"{shown}\" stopped unexpectedly."))
                    .with_detail(e.to_string())
            })??;
        let origin = self.config.typing.origin(shown);
        let mut read = 0;
        for (sheet, range) in &sheets {
            let mut sheet = Sheet {
                name: sheet,
                origin: &origin,
                read: &mut read,
            };
            if !self.send_sheet(range, &mut sheet, io).await? {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Sends the records of one sheet in batches. `false` once nothing
    /// downstream listens.
    ///
    /// # Errors
    /// A bad record with no error link.
    async fn send_sheet(
        &self,
        range: &Range<Data>,
        sheet: &mut Sheet<'_>,
        io: &mut NodeIo,
    ) -> Result<bool, Diagnostic> {
        let Some((top, left)) = range.start() else {
            return Ok(true);
        };
        let mut cells = Cells::new(&self.config.fields);
        let mut marked: Vec<Option<Rejection>> = Vec::new();
        let mut header = self.config.header;
        for (r, row) in range.rows().enumerate() {
            let at = top.saturating_add(u32::try_from(r).unwrap_or(u32::MAX));
            if at < self.config.skip_rows {
                continue;
            }
            if header {
                header = row.iter().all(|c| *c == Data::Empty);
                continue;
            }
            let mut bad = None;
            if !cells.push(row, left as usize, &mut bad) {
                continue;
            }
            match bad {
                Some((col, error)) => {
                    marked.resize(cells.len() - 1, None);
                    marked.push(Some(sheet.bad_cell(
                        cells.len() - 1,
                        at,
                        col,
                        &error,
                        &self.config,
                    )));
                }
                None if !marked.is_empty() => marked.push(None),
                None => {}
            }
            if cells.len() == BATCH_ROWS && !self.flush(&mut cells, &mut marked, sheet, io).await? {
                return Ok(false);
            }
        }
        if cells.len() > 0 {
            return self.flush(&mut cells, &mut marked, sheet, io).await;
        }
        Ok(true)
    }

    /// Types and sends the records held in `cells`, rejecting the
    /// `marked` ones. `false` once nothing downstream listens.
    ///
    /// # Errors
    /// A bad record with no error link.
    async fn flush(
        &self,
        cells: &mut Cells,
        marked: &mut Vec<Option<Rejection>>,
        sheet: &mut Sheet<'_>,
        io: &mut NodeIo,
    ) -> Result<bool, Diagnostic> {
        let raw = cells.finish(&self.config.typing)?;
        if !marked.is_empty() {
            marked.resize(raw.num_rows(), None);
        }
        self.config
            .typing
            .emit_marked(
                raw,
                io,
                sheet.read,
                Some(sheet.origin),
                std::mem::take(marked),
            )
            .await
    }
}

/// The sheet being sent, for messages.
struct Sheet<'a> {
    /// Sheet name.
    name: &'a str,
    /// File it is in.
    origin: &'a Origin,
    /// Records of the file sent so far.
    read: &'a mut u64,
}

impl Sheet<'_> {
    /// Rejection of record `row` (in its batch) for the error cell at
    /// sheet row `at`, field `col`.
    fn bad_cell(&self, row: usize, at: u32, col: usize, error: &str, c: &Checked) -> Rejection {
        let column = u16::try_from(col).unwrap_or(u16::MAX);
        let cell = rust_xlsxwriter::utility::row_col_to_cell(at, column);
        let field = &c.fields[col].name;
        Rejection::new(
            row,
            "bad_cell",
            format!(
                "Cell {cell} of sheet \"{}\" in \"{}\" holds the error {error}",
                self.name,
                self.origin.name()
            ),
        )
        .on_field(field)
    }
}

impl Node for Reader {
    /// Reads every workbook named by `file` in turn.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let c = &self.config;
            let place = io.vars.place(&c.file, c.storage.as_ref())?;
            for p in file_read::find_files(&c.file, &place).await? {
                if !self.read_file(&p, &mut io).await? {
                    break;
                }
            }
            Ok(())
        })
    }
}

/// Opens the workbook in `bytes` and loads the `wanted` sheets (the first
/// one when none are named), in order.
///
/// # Errors
/// Not a workbook, a workbook without sheets, or a sheet it lacks.
fn load(
    bytes: &[u8],
    wanted: &[String],
    file: &str,
) -> Result<Vec<(String, Range<Data>)>, Diagnostic> {
    let not_workbook = |e: calamine::Error| {
        Diagnostic::error(format!("\"{file}\" can't be read as a workbook.")).with_detail(format!(
            "{e} (xlsx, xlsm, xlsb, xls and ods files can be read)"
        ))
    };
    let mut book = open_workbook_auto_from_rs(Cursor::new(bytes)).map_err(not_workbook)?;
    let names = book.sheet_names();
    let picked: Vec<String> = if wanted.is_empty() {
        let first = names
            .first()
            .ok_or_else(|| Diagnostic::error(format!("\"{file}\" has no sheets.")))?;
        vec![first.clone()]
    } else {
        for (i, w) in wanted.iter().enumerate() {
            if !names.contains(w) {
                return Err(Diagnostic::error(format!(
                    "\"{file}\" has no sheet \"{w}\".{}",
                    suggest::hint(w, names.iter().map(String::as_str))
                ))
                .with_detail(format!("sheets: {}", names.join(", ")))
                .at_path(KeyPath::root().key("sheets").index(i)));
            }
        }
        wanted.to_vec()
    };
    picked
        .into_iter()
        .map(|s| {
            let range = book.worksheet_range(&s).map_err(not_workbook)?;
            Ok((s, range))
        })
        .collect()
}
