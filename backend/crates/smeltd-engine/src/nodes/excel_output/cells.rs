//! Turning record columns into sheet cells: one [`Kind`] per column,
//! chosen once per set of incoming fields, then a typed loop per batch.

use arrow_array::cast::AsArray;
use arrow_array::types::{Date32Type, Float64Type, TimestampMicrosecondType};
use arrow_array::{Array, RecordBatch};
use arrow_cast::cast;
use arrow_cast::display::{ArrayFormatter, FormatOptions};
use arrow_schema::{DataType, Schema, TimeUnit};
use chrono::{Datelike, NaiveDateTime, Timelike};
use rust_xlsxwriter::{ExcelDateTime, Format, Worksheet, XlsxError};
use smeltd_core::Diagnostic;

/// How the values of one column become cells.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Kind {
    /// Number cells (every integer, float and decimal type).
    Number,
    /// Boolean cells.
    Boolean,
    /// Date cells shown with the date format.
    Date,
    /// Date cells shown with the timestamp format, in UTC.
    Timestamp,
    /// Text cells straight from a UTF-8 column.
    Text,
    /// Text cells from Arrow's display form (binary as hex, and the rest).
    Display,
}

impl Kind {
    /// Kind of a column of type `ty`.
    pub(super) fn of(ty: &DataType) -> Self {
        match ty {
            t if t.is_numeric() => Self::Number,
            DataType::Boolean => Self::Boolean,
            DataType::Date32 | DataType::Date64 => Self::Date,
            DataType::Timestamp(..) => Self::Timestamp,
            DataType::Utf8 => Self::Text,
            _ => Self::Display,
        }
    }

    /// Kinds of every field of `schema`, in order.
    pub(super) fn all(schema: &Schema) -> Vec<Self> {
        schema
            .fields()
            .iter()
            .map(|f| Self::of(f.data_type()))
            .collect()
    }
}

/// Number formats of the date cells.
pub(super) struct Formats {
    /// Format of date cells.
    pub date: Format,
    /// Format of timestamp cells.
    pub timestamp: Format,
}

/// Writes the records of `batch` into `ws` from row `first`, one column
/// per field. `kinds` matches the batch's fields.
///
/// # Errors
/// A value a cell can't hold (a date outside 1900–9999, text past 32,767
/// characters), naming the field and the record.
pub(super) fn write_batch(
    ws: &mut Worksheet,
    batch: &RecordBatch,
    kinds: &[Kind],
    first: u32,
    formats: &Formats,
) -> Result<(), Diagnostic> {
    let schema = batch.schema();
    for (c, (kind, col)) in kinds.iter().zip(batch.columns()).enumerate() {
        let name = schema.field(c).name();
        // `c` is below the column limit, checked when the plan was built.
        let at = u16::try_from(c).map_err(|_| too_wide(c + 1))?;
        write_column(ws, col.as_ref(), *kind, first, at, formats)
            .map_err(|(row, e)| cell_problem(&e, name, row))?;
    }
    Ok(())
}

/// Writes one column at sheet column `c`. Errors carry the record index.
fn write_column(
    ws: &mut Worksheet,
    col: &dyn Array,
    kind: Kind,
    first: u32,
    c: u16,
    formats: &Formats,
) -> Result<(), (usize, XlsxError)> {
    let cast_err = |e: arrow_schema::ArrowError| (0, XlsxError::ParameterError(e.to_string()));
    let rows = (0..col.len()).filter(|&i| col.is_valid(i));
    let at = |i: usize| first + i as u32;
    match kind {
        Kind::Number => {
            let owned;
            let values = if col.data_type() == &DataType::Float64 {
                col.as_primitive::<Float64Type>()
            } else {
                owned = cast(col, &DataType::Float64).map_err(cast_err)?;
                owned.as_primitive::<Float64Type>()
            };
            for i in rows {
                ws.write_number(at(i), c, values.value(i))
                    .map_err(|e| (i, e))?;
            }
        }
        Kind::Boolean => {
            let values = col.as_boolean();
            for i in rows {
                ws.write_boolean(at(i), c, values.value(i))
                    .map_err(|e| (i, e))?;
            }
        }
        Kind::Date => {
            let owned = cast(col, &DataType::Date32).map_err(cast_err)?;
            let values = owned.as_primitive::<Date32Type>();
            for i in rows {
                let when = values.value_as_datetime(i);
                let cell = excel_date(when, false).map_err(|e| (i, e))?;
                ws.write_datetime_with_format(at(i), c, &cell, &formats.date)
                    .map_err(|e| (i, e))?;
            }
        }
        Kind::Timestamp => {
            // Same unit without a zone keeps the UTC instant as is.
            let ty = DataType::Timestamp(TimeUnit::Microsecond, None);
            let owned = cast(col, &ty).map_err(cast_err)?;
            let values = owned.as_primitive::<TimestampMicrosecondType>();
            for i in rows {
                let when = values.value_as_datetime(i);
                let cell = excel_date(when, true).map_err(|e| (i, e))?;
                ws.write_datetime_with_format(at(i), c, &cell, &formats.timestamp)
                    .map_err(|e| (i, e))?;
            }
        }
        Kind::Text => {
            let values = col.as_string::<i32>();
            for i in rows {
                ws.write_string(at(i), c, values.value(i))
                    .map_err(|e| (i, e))?;
            }
        }
        Kind::Display => {
            let f = ArrayFormatter::try_new(col, &FormatOptions::default()).map_err(cast_err)?;
            for i in rows {
                ws.write_string(at(i), c, f.value(i).to_string())
                    .map_err(|e| (i, e))?;
            }
        }
    }
    Ok(())
}

/// The sheet date of `when`, with its time when `time` is set.
///
/// # Errors
/// A date Excel can't show (before 1900 or after 9999).
fn excel_date(when: Option<NaiveDateTime>, time: bool) -> Result<ExcelDateTime, XlsxError> {
    let range = || XlsxError::DateTimeRangeError("outside the Excel range 1900-9999".to_owned());
    let when = when.ok_or_else(range)?;
    let year = u16::try_from(when.year()).map_err(|_| range())?;
    let day = ExcelDateTime::from_ymd(year, when.month() as u8, when.day() as u8)?;
    if !time {
        return Ok(day);
    }
    // A leap second shows as 1000 ms and up; Excel stops at 999.
    let milli = (when.nanosecond() / 1_000_000).min(999) as u16;
    day.and_hms_milli(
        when.hour() as u16,
        when.minute() as u8,
        when.second() as u8,
        milli,
    )
}

/// A sheet with `count` columns, past the limit.
pub(super) fn too_wide(count: usize) -> Diagnostic {
    Diagnostic::error(format!(
        "A sheet holds at most {} columns; the records have {count} fields.",
        super::MAX_COLUMNS
    ))
}

/// User-facing form of a cell that can't be written.
fn cell_problem(e: &XlsxError, field: &str, record: usize) -> Diagnostic {
    Diagnostic::error(format!(
        "Can't write field \"{field}\" of record {} to the sheet.",
        record + 1
    ))
    .with_detail(e.to_string())
}

#[cfg(test)]
mod tests {
    use arrow_schema::Field;

    use super::*;

    /// Every Arrow type maps to the kind of cell it reads best as.
    #[test]
    fn kinds() {
        for (ty, kind) in [
            (DataType::Int8, Kind::Number),
            (DataType::UInt64, Kind::Number),
            (DataType::Float32, Kind::Number),
            (DataType::Decimal128(38, 2), Kind::Number),
            (DataType::Boolean, Kind::Boolean),
            (DataType::Date64, Kind::Date),
            (DataType::Timestamp(TimeUnit::Second, None), Kind::Timestamp),
            (DataType::Utf8, Kind::Text),
            (DataType::LargeUtf8, Kind::Display),
            (DataType::Binary, Kind::Display),
        ] {
            assert_eq!(Kind::of(&ty), kind, "{ty}");
        }
        let s = Schema::new(vec![
            Field::new("a", DataType::Int64, true),
            Field::new("b", DataType::Utf8, true),
        ]);
        assert_eq!(Kind::all(&s), [Kind::Number, Kind::Text]);
    }

    /// Dates keep their day, times their milliseconds; years Excel
    /// can't show and missing values fail.
    #[test]
    fn dates() {
        let at = |s: &str| NaiveDateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S%.f").ok();
        let d = excel_date(at("2024-03-04 05:06:07.891"), true).expect("fits");
        let same = ExcelDateTime::from_ymd(2024, 3, 4)
            .and_then(|d| d.and_hms_milli(5, 6, 7, 891))
            .expect("date");
        assert_eq!(d.to_excel(), same.to_excel());
        let d = excel_date(at("2024-03-04 05:06:07.891"), false).expect("fits");
        assert_eq!(
            d.to_excel(),
            ExcelDateTime::from_ymd(2024, 3, 4).expect("d").to_excel()
        );
        for bad in [at("1800-01-01 00:00:00.0"), at("-5-01-01 00:00:00.0"), None] {
            assert!(matches!(
                excel_date(bad, true),
                Err(XlsxError::DateTimeRangeError(_))
            ));
        }
    }
}
