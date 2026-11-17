//! The workbook being built: a fresh one, or the values of an existing
//! one to append to.

use std::io::Cursor;

use arrow_array::RecordBatch;
use calamine::{Data, Reader as _, open_workbook_auto_from_rs};
use rust_xlsxwriter::{ExcelDateTime, Format, Workbook, Worksheet, XlsxError};
use smeltd_core::Diagnostic;

use super::MAX_ROWS;
use super::cells::{Formats, Kind, write_batch};

/// A workbook in memory and where the next record goes.
pub(super) struct Book {
    /// The workbook.
    workbook: Workbook,
    /// Index of the sheet the records go to.
    sheet: usize,
    /// Sheet row of the next record.
    next_row: u32,
    /// File as named in the config, for messages.
    file: String,
}

impl Book {
    /// A workbook holding one empty sheet named `sheet`.
    pub(super) fn new(sheet: &str, file: &str) -> Result<Self, Diagnostic> {
        let mut workbook = Workbook::new();
        workbook
            .add_worksheet()
            .set_name(sheet)
            .map_err(|e| book_problem(file, &e))?;
        Ok(Self {
            workbook,
            sheet: 0,
            next_row: 0,
            file: file.to_owned(),
        })
    }

    /// The cell values of every sheet of the workbook in `bytes`, with
    /// `sheet` added at the end when it lacks one. Records go under the
    /// last used row of `sheet`.
    ///
    /// # Errors
    /// Bytes that aren't a workbook, or a sheet that can't be read.
    pub(super) fn reopen(bytes: &[u8], sheet: &str, file: &str) -> Result<Self, Diagnostic> {
        let not_workbook = |e: calamine::Error| {
            Diagnostic::error(format!(
                "Can't append to \"{file}\": it can't be read as a workbook."
            ))
            .with_detail(e.to_string())
        };
        let mut old = open_workbook_auto_from_rs(Cursor::new(bytes)).map_err(not_workbook)?;
        let mut workbook = Workbook::new();
        let mut found = None;
        let stamp = Format::new().set_num_format("yyyy-mm-dd hh:mm:ss");
        for name in old.sheet_names() {
            let range = old.worksheet_range(&name).map_err(not_workbook)?;
            let ws = workbook.add_worksheet();
            ws.set_name(&name).map_err(|e| book_problem(file, &e))?;
            if let Some((top, left)) = range.start() {
                for (r, c, v) in range.used_cells() {
                    let (row, col) = (top + r as u32, left + c as u32);
                    let col =
                        u16::try_from(col).map_err(|_| super::cells::too_wide(col as usize))?;
                    copy(ws, row, col, v, &stamp).map_err(|e| book_problem(file, &e))?;
                }
            }
            if name == sheet {
                let next = range.end().map_or(0, |(bottom, _)| bottom + 1);
                found = Some((workbook.worksheets().len() - 1, next));
            }
        }
        let (index, next_row) = match found {
            Some(f) => f,
            None => {
                workbook
                    .add_worksheet()
                    .set_name(sheet)
                    .map_err(|e| book_problem(file, &e))?;
                (workbook.worksheets().len() - 1, 0)
            }
        };
        Ok(Self {
            workbook,
            sheet: index,
            next_row,
            file: file.to_owned(),
        })
    }

    /// True when the sheet holds no rows yet, so a header is due.
    pub(super) fn is_empty(&self) -> bool {
        self.next_row == 0
    }

    /// Writes `names` as a row.
    ///
    /// # Errors
    /// The sheet is full.
    pub(super) fn header<'a>(
        &mut self,
        names: impl Iterator<Item = &'a str>,
    ) -> Result<(), Diagnostic> {
        let row = self.take_rows(1)?;
        let file = self.file.clone();
        let ws = self.worksheet()?;
        for (c, name) in names.enumerate() {
            let c = u16::try_from(c).map_err(|_| super::cells::too_wide(c + 1))?;
            ws.write_string(row, c, name)
                .map_err(|e| book_problem(&file, &e))?;
        }
        Ok(())
    }

    /// Writes the records of `batch`, one row each.
    ///
    /// # Errors
    /// The sheet is full, or a value a cell can't hold.
    pub(super) fn write(
        &mut self,
        batch: &RecordBatch,
        kinds: &[Kind],
        formats: &Formats,
    ) -> Result<(), Diagnostic> {
        let first = self.take_rows(batch.num_rows())?;
        write_batch(self.worksheet()?, batch, kinds, first, formats)
    }

    /// The workbook as xlsx bytes, zipped at `level` (1 to 9, checked by
    /// the config).
    ///
    /// # Errors
    /// The library failing to assemble the file.
    pub(super) fn save(mut self, level: u8) -> Result<Vec<u8>, Diagnostic> {
        self.workbook
            .set_zip_compression_level(level)
            .save_to_buffer()
            .map_err(|e| book_problem(&self.file, &e))
    }

    /// Reserves `n` rows and returns the first.
    pub(super) fn take_rows(&mut self, n: usize) -> Result<u32, Diagnostic> {
        let first = self.next_row;
        let end = u32::try_from(n)
            .ok()
            .and_then(|n| first.checked_add(n))
            .filter(|&end| end <= MAX_ROWS)
            .ok_or_else(|| {
                Diagnostic::error(format!(
                    "\"{}\" is full: a sheet holds at most {MAX_ROWS} rows.",
                    self.file
                ))
                .with_detail("split the records over several sheets or files")
            })?;
        self.next_row = end;
        Ok(first)
    }

    /// The sheet the records go to.
    fn worksheet(&mut self) -> Result<&mut Worksheet, Diagnostic> {
        let file = &self.file;
        self.workbook
            .worksheet_from_index(self.sheet)
            .map_err(|e| book_problem(file, &e))
    }
}

/// Writes the old cell `v` at `row`, `col`; dates use `stamp`.
fn copy(ws: &mut Worksheet, row: u32, col: u16, v: &Data, stamp: &Format) -> Result<(), XlsxError> {
    match v {
        Data::Int(n) => ws.write_number(row, col, *n as f64),
        Data::Float(n) => ws.write_number(row, col, *n),
        Data::Bool(b) => ws.write_boolean(row, col, *b),
        Data::DateTime(d) if d.is_datetime() => {
            let (y, mo, da, h, mi, s, ms) = d.to_ymd_hms_milli();
            match ExcelDateTime::from_ymd(y, mo, da)
                .and_then(|t| t.and_hms_milli(h.into(), mi, s, ms))
            {
                Ok(t) => ws.write_datetime_with_format(row, col, &t, stamp),
                Err(_) => ws.write_number(row, col, d.as_f64()),
            }
        }
        Data::DateTime(d) => ws.write_number(row, col, d.as_f64()),
        Data::Empty => Ok(ws),
        other => ws.write_string(row, col, other.to_string()),
    }?;
    Ok(())
}

/// A workbook problem while writing `file`.
fn book_problem(file: &str, e: &XlsxError) -> Diagnostic {
    Diagnostic::error(format!("Can't build the workbook \"{file}\".")).with_detail(e.to_string())
}

#[cfg(test)]
mod tests {
    use calamine::{CellErrorType, ExcelDateTimeType};
    use rust_xlsxwriter::Workbook;

    use super::*;

    /// Every kind of old cell is copied; dates Excel can't hold and
    /// durations stay plain numbers.
    #[test]
    fn copies_every_cell_kind() {
        let mut wb = Workbook::new();
        let ws = wb.add_worksheet();
        let stamp = Format::new();
        let date = |v, t| Data::DateTime(calamine::ExcelDateTime::new(v, t, false));
        for (c, v) in [
            Data::Int(3),
            Data::Float(1.5),
            Data::Bool(false),
            Data::String("s".into()),
            Data::Error(CellErrorType::Div0),
            Data::Empty,
            date(45_292.25, ExcelDateTimeType::DateTime),
            date(1.5, ExcelDateTimeType::TimeDelta),
            date(5_000_000.0, ExcelDateTimeType::DateTime),
        ]
        .iter()
        .enumerate()
        {
            copy(ws, 0, c as u16, v, &stamp).expect("copied");
        }
        let book = Book {
            workbook: wb,
            sheet: 0,
            next_row: 1,
            file: "f".into(),
        };
        let bytes = book.save(6).expect("saved");
        let again = Book::reopen(&bytes, "Sheet1", "f").expect("reopened");
        assert_eq!(again.next_row, 1);
        assert!(!again.is_empty());
    }

    /// A missing sheet index and library errors read as workbook problems.
    #[test]
    fn bad_sheet_index() {
        let mut book = Book::new("S", "f.xlsx").expect("book");
        book.sheet = 7;
        let Err(d) = book.worksheet() else {
            panic!("sheet 7 found")
        };
        assert!(d.summary.contains("\"f.xlsx\""), "{}", d.summary);
    }
}
