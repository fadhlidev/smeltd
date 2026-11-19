//! Reading a query result from SQL Server through tiberius.
//!
//! The column types come with the result, before its first row. Values
//! arrive as [`ColumnData`]: integers of any width become integers. The
//! driver hands `money` over as a floating point number; it is read back
//! into a big_number with its 4 digits after the point, which is exact up
//! to [`MONEY_EXACT`] (about 112 billion) and refused beyond.

use std::fmt::Write as _;

use chrono::{DateTime, NaiveDate, NaiveDateTime, NaiveTime, Utc};
use futures_util::TryStreamExt as _;
use smeltd_core::{Diagnostic, ValueType};
use tiberius::{ColumnData, ColumnType, FromSql};

use super::batch::{Batch, Cell, Sink, days, rescale, unreadable};
use super::read::{query_failed, sql_key};
use crate::connections::SqlServerClient;

/// The smeltd type of a SQL Server column of type `ty`; `None` when it has
/// none.
fn value_type(ty: ColumnType) -> Option<ValueType> {
    use ColumnType as C;
    Some(match ty {
        C::Bit | C::Bitn => ValueType::Boolean,
        C::Int1 | C::Int2 | C::Int4 | C::Int8 | C::Intn => ValueType::Integer,
        C::Float4 | C::Float8 | C::Floatn => ValueType::Number,
        C::Decimaln | C::Numericn | C::Money | C::Money4 => ValueType::BigNumber,
        C::Daten => ValueType::Date,
        C::Datetime4 | C::Datetime | C::Datetimen | C::Datetime2 | C::DatetimeOffsetn => {
            ValueType::Timestamp
        }
        C::Guid
        | C::BigVarChar
        | C::BigChar
        | C::NVarchar
        | C::NChar
        | C::Xml
        | C::Text
        | C::NText
        | C::Timen => ValueType::String,
        C::BigVarBin | C::BigBinary | C::Image => ValueType::Binary,
        C::Null | C::Udt | C::SSVariant => return None,
    })
}

/// The largest `money` value, in ten-thousandths, read back exactly from
/// the driver's floating point number (2^50, about 112 billion). The
/// driver divides by 10^4 and this module multiplies back, each step off by
/// at most one part in 2^53, so below 2^51 the error stays under half a
/// ten-thousandth and rounding restores the value; 2^50 leaves a margin.
const MONEY_EXACT: f64 = 1_125_899_906_842_624.0;

/// Whether a column of type `ty` is `money` or `smallmoney`.
fn is_money(ty: ColumnType) -> bool {
    matches!(ty, ColumnType::Money | ColumnType::Money4)
}

/// The big_number cell of a `money` value the driver gave as `v`, exact
/// to its 4 digits after the point. A float cell of a money column becomes
/// a decimal; others pass through.
///
/// # Errors
/// A value beyond [`MONEY_EXACT`] ten-thousandths, whose cents the driver
/// may have lost: it is refused rather than read wrong.
fn money(c: Cell<'_>) -> Result<Cell<'_>, String> {
    let Cell::Float(v) = c else {
        return Ok(c);
    };
    let scaled = (v * 1e4).round();
    if !scaled.is_finite() || scaled.abs() > MONEY_EXACT {
        return Err(
            "the money value is too large to read exactly; cast it to decimal(19,4) in the query"
                .to_owned(),
        );
    }
    // In range by the check above, and a whole number after `round`.
    #[expect(clippy::cast_possible_truncation)]
    let scaled = scaled as i64;
    rescale(i128::from(scaled), 4).map(Cell::Decimal)
}

/// Reads `data` as a `T`, which it holds (not null).
fn get<'a, T: FromSql<'a>>(data: &'a ColumnData<'static>) -> Result<T, String> {
    T::from_sql(data)
        .map_err(|e| e.to_string())?
        .ok_or_else(|| "the value is missing".to_owned())
}

/// The cell of `data`; `buf` holds text made for it (uuids, times).
///
/// # Errors
/// A value that doesn't fit its smeltd type.
fn cell<'a>(data: &'a ColumnData<'static>, buf: &'a mut String) -> Result<Cell<'a>, String> {
    use ColumnData as D;
    Ok(match data {
        D::U8(None)
        | D::I16(None)
        | D::I32(None)
        | D::I64(None)
        | D::F32(None)
        | D::F64(None)
        | D::Bit(None)
        | D::String(None)
        | D::Guid(None)
        | D::Binary(None)
        | D::Numeric(None)
        | D::Xml(None)
        | D::DateTime(None)
        | D::SmallDateTime(None)
        | D::Time(None)
        | D::Date(None)
        | D::DateTime2(None)
        | D::DateTimeOffset(None) => Cell::Null,
        D::U8(Some(v)) => Cell::Int(i64::from(*v)),
        D::I16(Some(v)) => Cell::Int(i64::from(*v)),
        D::I32(Some(v)) => Cell::Int(i64::from(*v)),
        D::I64(Some(v)) => Cell::Int(*v),
        D::F32(Some(v)) => Cell::Float(f64::from(*v)),
        D::F64(Some(v)) => Cell::Float(*v),
        D::Bit(Some(v)) => Cell::Bool(*v),
        D::String(Some(v)) => Cell::Text(v),
        D::Xml(Some(v)) => Cell::Text(v.as_ref().as_ref()),
        D::Binary(Some(v)) => Cell::Bytes(v),
        D::Numeric(Some(n)) => Cell::Decimal(rescale(n.value(), n.scale())?),
        D::Guid(Some(g)) => {
            buf.clear();
            let _ = write!(buf, "{g}");
            Cell::Text(buf)
        }
        D::Time(Some(_)) => {
            buf.clear();
            let _ = write!(buf, "{}", get::<NaiveTime>(data)?);
            Cell::Text(buf)
        }
        D::Date(Some(_)) => Cell::Date(days(get::<NaiveDate>(data)?)),
        D::DateTime(Some(_)) | D::SmallDateTime(Some(_)) | D::DateTime2(Some(_)) => {
            Cell::Timestamp(get::<NaiveDateTime>(data)?.and_utc().timestamp_micros())
        }
        D::DateTimeOffset(Some(_)) => {
            Cell::Timestamp(get::<DateTime<Utc>>(data)?.timestamp_micros())
        }
    })
}

/// Runs `sql` on a SQL Server connection and sends the rows of its first
/// result. Stops early, without an error, once nothing downstream listens.
///
/// # Errors
/// The query fails, returns a column the node can't read, or more than one
/// result, or a value doesn't fit its column.
pub(crate) async fn read(
    conn: &mut SqlServerClient,
    sql: &str,
    io: &mut impl Sink,
) -> Result<(), Diagnostic> {
    let mut stream = conn.simple_query(sql).await.map_err(query_failed)?;
    let Some(cols) = stream.columns().await.map_err(query_failed)? else {
        return Ok(());
    };
    let mut columns = Vec::with_capacity(cols.len());
    let mut monies = Vec::with_capacity(cols.len());
    for c in cols {
        let ty = value_type(c.column_type())
            .ok_or_else(|| unreadable(c.name(), &format!("{:?}", c.column_type()), &sql_key()))?;
        columns.push((c.name().to_owned(), ty));
        monies.push(is_money(c.column_type()));
    }
    let mut batch = Batch::new(columns, &sql_key())?;
    let mut rows = stream.into_row_stream();
    let (mut n, mut buf) = (0_u64, String::new());
    while let Some(row) = rows.try_next().await.map_err(query_failed)? {
        if row.result_index() > 0 {
            return Err(Diagnostic::error(
                "The query returned more than one result. Give one statement that returns rows.",
            )
            .at_path(sql_key()));
        }
        n += 1;
        for (i, (_, data)) in row.cells().enumerate() {
            let c = cell(data, &mut buf)
                .and_then(|c| if monies[i] { money(c) } else { Ok(c) })
                .map_err(|e| batch.bad(i, n, e))?;
            batch.push(i, n, c)?;
        }
        batch.end_row();
        if !batch.send_full(io).await? {
            return Ok(());
        }
    }
    batch.send_rest(io).await
}

#[cfg(test)]
mod tests {
    use std::borrow::Cow;

    use tiberius::numeric::Numeric;

    use super::*;

    /// Column types map to smeltd types; variants and user types don't.
    #[test]
    fn maps_column_types() {
        use ColumnType as C;
        for (ty, want) in [
            (C::Bitn, ValueType::Boolean),
            (C::Intn, ValueType::Integer),
            (C::Money, ValueType::BigNumber),
            (C::Money4, ValueType::BigNumber),
            (C::Floatn, ValueType::Number),
            (C::Numericn, ValueType::BigNumber),
            (C::Daten, ValueType::Date),
            (C::DatetimeOffsetn, ValueType::Timestamp),
            (C::Guid, ValueType::String),
            (C::Timen, ValueType::String),
            (C::Image, ValueType::Binary),
        ] {
            assert_eq!(value_type(ty), Some(want), "{ty:?}");
        }
        assert_eq!(value_type(ColumnType::SSVariant), None);
        assert_eq!(value_type(ColumnType::Udt), None);
    }

    /// Values become cells of their kind; nulls of any kind are null.
    #[test]
    fn reads_values() {
        let mut buf = String::new();
        let mut c = |d: ColumnData<'static>| cell(&d, &mut buf).map(|c| format!("{c:?}"));
        assert_eq!(c(ColumnData::U8(Some(7))), Ok("Int(7)".into()));
        assert_eq!(c(ColumnData::I16(Some(-2))), Ok("Int(-2)".into()));
        assert_eq!(c(ColumnData::I32(Some(3))), Ok("Int(3)".into()));
        assert_eq!(c(ColumnData::F32(Some(1.5))), Ok("Float(1.5)".into()));
        assert_eq!(c(ColumnData::Bit(Some(true))), Ok("Bool(true)".into()));
        assert_eq!(
            c(ColumnData::String(Some(Cow::Borrowed("x")))),
            Ok("Text(\"x\")".into())
        );
        assert_eq!(
            c(ColumnData::Binary(Some(Cow::Borrowed(&[1, 2])))),
            Ok("Bytes([1, 2])".into())
        );
        assert_eq!(
            c(ColumnData::Numeric(Some(Numeric::new_with_scale(125, 2)))),
            Ok(format!("Decimal({})", 125 * 10_i128.pow(8)))
        );
        assert_eq!(c(ColumnData::Guid(None)), Ok("Null".into()));
        assert_eq!(c(ColumnData::DateTimeOffset(None)), Ok("Null".into()));
        let g = uuid_of("67e55044-10b1-426f-9247-bb680e5fe0c8");
        assert_eq!(
            c(ColumnData::Guid(Some(g))),
            Ok("Text(\"67e55044-10b1-426f-9247-bb680e5fe0c8\")".into())
        );
    }

    /// Money reads exact to its 4 digits, as the driver gives it (the
    /// value in ten-thousandths divided by 10^4); a value past 2^50
    /// ten-thousandths is refused; other cells pass through.
    #[test]
    fn reads_money() {
        let scale = 10_i128.pow(6);
        #[expect(clippy::cast_precision_loss)] // Exact: all below 2^53.
        let wire = |n: i64| Cell::Float(n as f64 / 1e4);
        assert_eq!(money(wire(123_400)), Ok(Cell::Decimal(123_400 * scale)));
        assert_eq!(money(wire(-1)), Ok(Cell::Decimal(-scale)));
        for n in [
            1_125_899_906_842_623,
            1_125_899_906_842_624,
            999_999_999_999_999,
        ] {
            assert_eq!(money(wire(n)), Ok(Cell::Decimal(i128::from(n) * scale)));
        }
        assert!(money(wire(1_125_899_906_842_625)).is_err());
        assert!(money(Cell::Float(922_337_203_685_477.0)).is_err());
        assert!(money(Cell::Float(f64::NAN)).is_err());
        assert_eq!(money(Cell::Null), Ok(Cell::Null));
        assert!(is_money(ColumnType::Money4));
        assert!(!is_money(ColumnType::Float8));
    }

    /// Dates and times read through chrono.
    #[test]
    fn reads_dates_and_times() {
        use tiberius::IntoSql as _;
        let mut buf = String::new();
        let date = NaiveDate::from_ymd_opt(1970, 1, 3).expect("date");
        let time = NaiveTime::from_hms_opt(1, 2, 3).expect("time");
        let at = date.and_time(time);
        let d = date.into_sql();
        assert_eq!(cell(&d, &mut buf), Ok(Cell::Date(2)));
        let t = time.into_sql();
        assert_eq!(cell(&t, &mut buf), Ok(Cell::Text("01:02:03")));
        let ts = at.into_sql();
        assert_eq!(
            cell(&ts, &mut buf),
            Ok(Cell::Timestamp(at.and_utc().timestamp_micros()))
        );
        let tz = at.and_utc().into_sql();
        assert_eq!(
            cell(&tz, &mut buf),
            Ok(Cell::Timestamp(at.and_utc().timestamp_micros()))
        );
    }

    /// The uuid of `s`.
    fn uuid_of(s: &str) -> tiberius::Uuid {
        s.parse().expect("uuid")
    }
}
