//! Turning spreadsheet cells into text values, one record at a time.

use std::fmt::Write as _;
use std::sync::Arc;

use arrow_array::builder::{ArrayBuilder, StringBuilder};
use arrow_array::{ArrayRef, RecordBatch};
use calamine::{Data, ExcelDateTime};
use chrono::NaiveDate;
use chrono::format::{Item, StrftimeItems};
use smeltd_core::ValueType;

use crate::nodes::file_read::{TextField, Typing, arrow_problem};
use smeltd_core::Diagnostic;

/// How one field writes the cells it reads.
struct Column {
    /// Strftime pattern for date cells, when the field has a date mask.
    mask: Option<Vec<Item<'static>>>,
}

/// Text columns being filled for one batch of records.
pub(super) struct Cells {
    /// Per field, how its cells are written.
    columns: Vec<Column>,
    /// Per field, the values so far.
    builders: Vec<StringBuilder>,
    /// Scratch text for dates being written.
    scratch: String,
}

impl Cells {
    /// Empty columns for `fields`. Date masks are compiled once here.
    pub(super) fn new(fields: &[TextField]) -> Self {
        let columns = fields
            .iter()
            .map(|f| Column {
                mask: match (f.ty, &f.format.mask) {
                    (ValueType::Date | ValueType::Timestamp, Some(m)) => {
                        StrftimeItems::new(m).parse_to_owned().ok()
                    }
                    _ => None,
                },
            })
            .collect();
        Self {
            columns,
            builders: fields.iter().map(|_| StringBuilder::new()).collect(),
            scratch: String::new(),
        }
    }

    /// Records held so far.
    pub(super) fn len(&self) -> usize {
        self.builders.first().map_or(0, |b| b.len())
    }

    /// Adds the record of `row`, whose first cell sits in column `left`
    /// (0 for A); field `i` reads column `i`, missing cells are empty.
    /// Returns `false` and adds nothing when every field is empty. The
    /// error text of the first error cell comes back in `bad` with the
    /// field index.
    pub(super) fn push(
        &mut self,
        row: &[Data],
        left: usize,
        bad: &mut Option<(usize, String)>,
    ) -> bool {
        let cell = |i: usize| {
            i.checked_sub(left)
                .and_then(|c| row.get(c))
                .unwrap_or(&Data::Empty)
        };
        if (0..self.columns.len()).all(|i| is_blank(cell(i))) {
            return false;
        }
        for (i, (col, b)) in self.columns.iter().zip(&mut self.builders).enumerate() {
            let cell = cell(i);
            if let Data::Error(e) = cell
                && bad.is_none()
            {
                *bad = Some((i, e.to_string()));
            }
            write_cell(cell, col, b, &mut self.scratch);
        }
        true
    }

    /// The records held as a batch of `typing`'s raw layout, emptying the
    /// columns for the next batch.
    ///
    /// # Errors
    /// Arrow refusing the batch (a bug).
    pub(super) fn finish(&mut self, typing: &Typing) -> Result<RecordBatch, Diagnostic> {
        let columns: Vec<ArrayRef> = self
            .builders
            .iter_mut()
            .map(|b| Arc::new(b.finish()) as ArrayRef)
            .collect();
        RecordBatch::try_new(typing.raw_schema(), columns).map_err(arrow_problem)
    }
}

/// Whether `cell` holds nothing (empty, or empty text).
fn is_blank(cell: &Data) -> bool {
    match cell {
        Data::Empty => true,
        Data::String(s) => s.is_empty(),
        _ => false,
    }
}

/// Appends `cell` as text to `b`, or null when blank.
fn write_cell(cell: &Data, col: &Column, b: &mut StringBuilder, scratch: &mut String) {
    // Writes into the builder can't fail; `write!` only reports errors of
    // the formatted value, and these values format infallibly.
    let _ = match cell {
        Data::Empty => {
            b.append_null();
            return;
        }
        Data::String(s) if s.is_empty() => {
            b.append_null();
            return;
        }
        Data::String(s) | Data::DateTimeIso(s) | Data::DurationIso(s) => b.write_str(s),
        Data::Int(v) => write!(b, "{v}"),
        Data::Bool(v) => write!(b, "{v}"),
        Data::Float(v) => write!(b, "{v}"),
        Data::DateTime(dt) if dt.is_datetime() => {
            write_date(dt, col.mask.as_deref(), scratch);
            b.write_str(scratch)
        }
        Data::DateTime(dt) => write!(b, "{}", dt.as_f64()),
        Data::Error(e) => write!(b, "{e}"),
    };
    b.append_value("");
}

/// `dt` as text in `out`: with `mask` when given, else ISO 8601 (the
/// date alone when there is no time of day).
fn write_date(dt: &ExcelDateTime, mask: Option<&[Item<'static>]>, out: &mut String) {
    let (y, mo, d, h, mi, s, ms) = dt.to_ymd_hms_milli();
    out.clear();
    if let Some(items) = mask {
        let at =
            NaiveDate::from_ymd_opt(i32::from(y), u32::from(mo), u32::from(d)).and_then(|day| {
                day.and_hms_milli_opt(u32::from(h), u32::from(mi), u32::from(s), u32::from(ms))
            });
        if let Some(at) = at
            && write!(out, "{}", at.format_with_items(items.iter())).is_ok()
        {
            return;
        }
        out.clear();
    }
    let _ = write!(out, "{y:04}-{mo:02}-{d:02}");
    if (h, mi, s, ms) != (0, 0, 0, 0) {
        let _ = write!(out, "T{h:02}:{mi:02}:{s:02}");
        if ms > 0 {
            let _ = write!(out, ".{ms:03}");
        }
    }
}

#[cfg(test)]
mod tests {
    use calamine::{CellErrorType, ExcelDateTimeType};

    use super::*;
    use crate::types::Format;

    /// A field of type `ty` with `mask`.
    fn field(ty: ValueType, mask: Option<&str>) -> TextField {
        TextField {
            name: "f".into(),
            ty,
            scale: None,
            format: Format {
                mask: mask.map(str::to_owned),
                decimal: None,
                grouping: None,
            },
            width: None,
        }
    }

    /// Text written for `cell` by a field like `f`.
    fn text(f: TextField, cell: Data) -> Option<String> {
        let mut c = Cells::new(std::slice::from_ref(&f));
        let mut bad = None;
        assert!(c.push(&[cell], 0, &mut bad));
        let a = c.builders[0].finish();
        (!arrow_array::Array::is_null(&a, 0)).then(|| a.value(0).to_owned())
    }

    /// A date serial (1900 epoch).
    fn date(v: f64) -> Data {
        Data::DateTime(ExcelDateTime::new(v, ExcelDateTimeType::DateTime, false))
    }

    /// Every kind of cell becomes the text smeltd reads for it.
    #[test]
    fn cells_as_text() {
        let s = |c| text(field(ValueType::String, None), c);
        assert_eq!(s(Data::Int(7)).as_deref(), Some("7"));
        assert_eq!(s(Data::Float(2.5)).as_deref(), Some("2.5"));
        assert_eq!(s(Data::Float(3.0)).as_deref(), Some("3"));
        assert_eq!(s(Data::Bool(true)).as_deref(), Some("true"));
        assert_eq!(s(Data::String("x".into())).as_deref(), Some("x"));
        assert_eq!(
            s(Data::DateTimeIso("2024-01-02".into())).as_deref(),
            Some("2024-01-02")
        );
        assert_eq!(s(Data::DurationIso("PT1H".into())).as_deref(), Some("PT1H"));
        assert_eq!(s(date(45293.0)).as_deref(), Some("2024-01-02"));
        assert_eq!(s(date(45293.5)).as_deref(), Some("2024-01-02T12:00:00"));
        assert_eq!(
            s(date(45_293.500_005_787)).as_deref(),
            Some("2024-01-02T12:00:00.500")
        );
        let span = Data::DateTime(ExcelDateTime::new(1.5, ExcelDateTimeType::TimeDelta, false));
        assert_eq!(s(span).as_deref(), Some("1.5"));
        assert_eq!(
            s(Data::Error(CellErrorType::Div0)).as_deref(),
            Some("#DIV/0!")
        );
    }

    /// Date masks shape date cells; a mask that can't write the date falls
    /// back to ISO.
    #[test]
    fn masks_and_separators() {
        let d = field(ValueType::Date, Some("%d/%m/%Y"));
        assert_eq!(text(d, date(45293.0)).as_deref(), Some("02/01/2024"));
        let tz = field(ValueType::Timestamp, Some("%Y %z"));
        assert_eq!(text(tz, date(45293.0)).as_deref(), Some("2024-01-02"));
    }

    /// Blank cells are null; all-blank rows are skipped; short rows get
    /// nulls; the first error cell is reported.
    #[test]
    fn blanks_and_errors() {
        let fields = [
            field(ValueType::String, None),
            field(ValueType::String, None),
        ];
        let mut c = Cells::new(&fields);
        let mut bad = None;
        assert!(!c.push(&[Data::Empty, Data::String(String::new())], 0, &mut bad));
        assert!(!c.push(&[], 0, &mut bad));
        assert!(!c.push(&[Data::Int(9)], 2, &mut bad), "past the last field");
        assert_eq!(c.len(), 0);
        assert!(c.push(&[Data::Int(1)], 0, &mut bad));
        assert!(
            c.push(&[Data::Int(2)], 1, &mut bad),
            "sheet starts at column B"
        );
        assert!(bad.is_none());
        let err = [
            Data::Error(CellErrorType::NA),
            Data::Error(CellErrorType::Ref),
        ];
        assert!(c.push(&err, 0, &mut bad));
        assert_eq!(bad, Some((0, "#N/A".to_owned())));
        assert_eq!(c.len(), 3);
        let a = c.builders[0].finish();
        assert_eq!(a.value(0), "1");
        assert!(arrow_array::Array::is_null(&a, 1));
        let b = c.builders[1].finish();
        assert!(arrow_array::Array::is_null(&b, 0));
        assert_eq!(b.value(1), "2");
    }
}
