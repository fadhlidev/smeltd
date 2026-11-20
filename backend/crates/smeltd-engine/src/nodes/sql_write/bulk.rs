//! Bulk loading into SQL Server: rows go out as one `INSERT BULK` stream
//! per batch instead of many parameterised insert statements.
//!
//! The bulk encoder is strict: each value must match the server's own
//! type of its column exactly, and a value it refuses mid-stream leaves
//! the connection unusable. So the columns are described once from the
//! server, only types whose every value can be checked up front take this
//! path, and a batch is checked whole before its first row is sent. Any
//! other column type, or a value the column can't take (too long, out of
//! range, a null where none is allowed), sends the batch through plain
//! inserts instead, where the server reports the problem itself.
//!
//! The load checks constraints, keeps nulls and fires triggers, so it
//! stores exactly what the insert statements would.

use std::borrow::Cow;

use arrow_array::Array as _;
use tiberius::numeric::Numeric;
use tiberius::time::{Date, DateTime2, DateTimeOffset, Time};
use tiberius::{
    BaseMetaDataColumn, ColumnData, FixedLenType, SqlBulkCopyOption, SqlBulkCopyOptions, TokenRow,
    TypeInfo, VarLenType,
};

use super::bind::{Col, Cols, normal};
use crate::connections::SqlServerClient;
use crate::dialect::Dialect;

/// Days from 0001-01-01, where SQL Server dates count from, to 1970-01-01,
/// where Arrow dates count from.
const EPOCH_DAYS: i64 = 719_162;

/// Days from 0001-01-01 to 9999-12-31, the last date SQL Server holds.
const MAX_DAYS: i64 = 3_652_058;

/// Microseconds in a day.
const DAY_MICROS: i64 = 86_400_000_000;

/// What a column of the target table takes, for the types bulk loading
/// handles.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Kind {
    /// An integer of this many bytes (1 is the unsigned `tinyint`).
    Int(u8),
    /// `float` (8 bytes).
    Float,
    /// `decimal` or `numeric`.
    Decimal {
        /// Most digits a value has.
        precision: u8,
        /// Digits after the point.
        scale: u8,
    },
    /// `bit`.
    Bit,
    /// `nvarchar`, holding at most this many bytes of UTF-16.
    Text(usize),
    /// `varbinary`, holding at most this many bytes.
    Bytes(usize),
    /// `date`.
    Date,
    /// `datetime2` or (with `offset`) `datetimeoffset`, at a scale of 6
    /// or 7 so microseconds are kept exactly.
    Stamp {
        /// Digits of the second's fraction.
        scale: u8,
        /// `datetimeoffset`: stored with a zero offset.
        offset: bool,
    },
}

/// One column of the target table as bulk loading sees it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Column {
    /// The values it takes.
    pub kind: Kind,
    /// Whether it takes nulls.
    pub nullable: bool,
}

/// Describes a column of the server for bulk loading; `None` when its
/// type isn't one bulk loading handles, or it can't be written.
pub(crate) fn column(base: &BaseMetaDataColumn) -> Option<Column> {
    if !base.is_updateable() {
        return None;
    }
    let (kind, fixed) = match &base.ty {
        TypeInfo::FixedLen(t) => (
            match t {
                FixedLenType::Int1 => Kind::Int(1),
                FixedLenType::Int2 => Kind::Int(2),
                FixedLenType::Int4 => Kind::Int(4),
                FixedLenType::Int8 => Kind::Int(8),
                FixedLenType::Float8 => Kind::Float,
                FixedLenType::Bit => Kind::Bit,
                _ => return None,
            },
            true,
        ),
        TypeInfo::VarLenSized(v) => (
            match (v.r#type(), v.len()) {
                (VarLenType::Intn, n @ (1 | 2 | 4 | 8)) => Kind::Int(u8::try_from(n).ok()?),
                (VarLenType::Floatn, 8) => Kind::Float,
                (VarLenType::Bitn, _) => Kind::Bit,
                (VarLenType::NVarchar, n) => Kind::Text(n),
                (VarLenType::BigVarBin, n) => Kind::Bytes(n),
                (VarLenType::Daten, _) => Kind::Date,
                (VarLenType::Datetime2, n @ (6 | 7)) => Kind::Stamp {
                    scale: u8::try_from(n).ok()?,
                    offset: false,
                },
                (VarLenType::DatetimeOffsetn, n @ (6 | 7)) => Kind::Stamp {
                    scale: u8::try_from(n).ok()?,
                    offset: true,
                },
                _ => return None,
            },
            false,
        ),
        TypeInfo::VarLenSizedPrecision {
            ty: VarLenType::Decimaln | VarLenType::Numericn,
            precision,
            scale,
            ..
        } => (
            Kind::Decimal {
                precision: *precision,
                scale: *scale,
            },
            false,
        ),
        _ => return None,
    };
    Some(Column {
        kind,
        // Fixed-length types carry no null marker on the wire.
        nullable: base.is_nullable() && !fixed,
    })
}

/// `value` at `from` digits after the point, moved to `to` digits,
/// rounding half away from zero as the server does. `None` on overflow.
pub(crate) fn rescale(value: i128, from: u8, to: u8) -> Option<i128> {
    if to >= from {
        return value.checked_mul(10_i128.checked_pow(u32::from(to - from))?);
    }
    let factor = 10_i128.checked_pow(u32::from(from - to))?;
    let half = factor / 2;
    let up = if value >= 0 {
        value.checked_add(half)?
    } else {
        value.checked_sub(half)?
    };
    Some(up / factor)
}

/// Whether `value` (an unscaled decimal) has at most `precision` digits.
fn fits(value: i128, precision: u8) -> bool {
    10_u128
        .checked_pow(u32::from(precision))
        .is_none_or(|limit| value.unsigned_abs() < limit)
}

/// The SQL Server timestamp `micros` after 1970-01-01 UTC at `scale`
/// (6 or 7), `None` outside the years 1 to 9999.
pub(crate) fn stamp(micros: i64, scale: u8) -> Option<DateTime2> {
    let days = micros.div_euclid(DAY_MICROS) + EPOCH_DAYS;
    let rest = u64::try_from(micros.rem_euclid(DAY_MICROS)).ok()?;
    let increments = if scale == 7 { rest * 10 } else { rest };
    Some(DateTime2::new(day(days)?, Time::new(increments, scale)))
}

/// The SQL Server date `days` after 0001-01-01, `None` outside the years
/// 1 to 9999.
fn day(days: i64) -> Option<Date> {
    (0..=MAX_DAYS)
        .contains(&days)
        .then(|| u32::try_from(days).ok().map(Date::new))
        .flatten()
}

/// Whether `col` goes into a column of `kind` without the server
/// converting it.
pub(crate) const fn compatible(col: &Col<'_>, kind: Kind) -> bool {
    matches!(
        (col, kind),
        (Col::Int(_), Kind::Int(_))
            | (Col::Float(_), Kind::Float)
            | (Col::Decimal(..), Kind::Decimal { .. })
            | (Col::Bool(_), Kind::Bit)
            | (Col::Text(_), Kind::Text(_))
            | (Col::Bytes(_), Kind::Bytes(_))
            | (Col::Date(_), Kind::Date)
            | (Col::Timestamp(_), Kind::Stamp { .. })
    )
}

/// The null a column of `kind` takes.
const fn null(kind: Kind) -> ColumnData<'static> {
    match kind {
        Kind::Int(1) => ColumnData::U8(None),
        Kind::Int(2) => ColumnData::I16(None),
        Kind::Int(4) => ColumnData::I32(None),
        Kind::Int(_) => ColumnData::I64(None),
        Kind::Float => ColumnData::F64(None),
        Kind::Decimal { .. } => ColumnData::Numeric(None),
        Kind::Bit => ColumnData::Bit(None),
        Kind::Text(_) => ColumnData::String(None),
        Kind::Bytes(_) => ColumnData::Binary(None),
        Kind::Date => ColumnData::Date(None),
        Kind::Stamp { offset: true, .. } => ColumnData::DateTimeOffset(None),
        Kind::Stamp { offset: false, .. } => ColumnData::DateTime2(None),
    }
}

/// Whether `col` holds a null at `row`.
fn is_null(col: &Col<'_>, row: usize) -> bool {
    match col {
        Col::Int(a) => a.is_null(row),
        Col::Float(a) => a.is_null(row),
        Col::Decimal(a, _) => a.is_null(row),
        Col::Bool(a) => a.is_null(row),
        Col::Text(a) => a.is_null(row),
        Col::Date(a) => a.is_null(row),
        Col::Timestamp(a) => a.is_null(row),
        Col::Bytes(a) => a.is_null(row),
    }
}

/// The value of `col` at `row` as column `to` takes it; `None` when the
/// column can't take it as is (out of range, too long, a null where none
/// is allowed, or a type the server would convert), so the batch must go
/// through plain inserts.
pub(crate) fn value<'a>(col: &Col<'a>, to: Column, row: usize) -> Option<ColumnData<'a>> {
    if !compatible(col, to.kind) {
        return None;
    }
    if is_null(col, row) {
        return to.nullable.then(|| null(to.kind));
    }
    Some(match (col, to.kind) {
        (Col::Int(a), Kind::Int(1)) => ColumnData::U8(Some(u8::try_from(a.value(row)).ok()?)),
        (Col::Int(a), Kind::Int(2)) => ColumnData::I16(Some(i16::try_from(a.value(row)).ok()?)),
        (Col::Int(a), Kind::Int(4)) => ColumnData::I32(Some(i32::try_from(a.value(row)).ok()?)),
        (Col::Int(a), _) => ColumnData::I64(Some(a.value(row))),
        (Col::Float(a), _) => ColumnData::F64(Some(a.value(row))),
        (Col::Bool(a), _) => ColumnData::Bit(Some(a.value(row))),
        (Col::Decimal(a, s), Kind::Decimal { precision, scale }) => {
            let (v, from) = normal(a.value(row), *s)?;
            let v = rescale(v, from, scale)?;
            ColumnData::Numeric(Some(
                fits(v, precision).then(|| Numeric::new_with_scale(v, scale))?,
            ))
        }
        (Col::Text(a), Kind::Text(max)) => {
            let s = a.value(row);
            // UTF-16 never takes more units than UTF-8 takes bytes.
            let fit = s.len() * 2 <= max || s.encode_utf16().count() * 2 <= max;
            ColumnData::String(Some(fit.then_some(Cow::Borrowed(s))?))
        }
        (Col::Bytes(a), Kind::Bytes(max)) => {
            let b = a.value(row);
            ColumnData::Binary(Some((b.len() <= max).then_some(Cow::Borrowed(b))?))
        }
        (Col::Date(a), _) => ColumnData::Date(Some(day(i64::from(a.value(row)) + EPOCH_DAYS)?)),
        (Col::Timestamp(a), Kind::Stamp { scale, offset }) => {
            let t = stamp(a.value(row), scale)?;
            if offset {
                ColumnData::DateTimeOffset(Some(DateTimeOffset::new(t, 0)))
            } else {
                ColumnData::DateTime2(Some(t))
            }
        }
        _ => return None,
    })
}

/// Whether every value of `cols` (`rows` rows) goes into `to` as is.
pub(crate) fn loadable(cols: &Cols<'_>, to: &[Column], rows: usize) -> bool {
    cols.0.len() == to.len()
        && cols.0.iter().zip(to).all(|(c, t)| compatible(c, t.kind))
        && (0..rows).all(|r| {
            cols.0
                .iter()
                .zip(to)
                .all(|(c, t)| value(c, *t, r).is_some())
        })
}

/// The target table as last described, so each batch isn't described
/// again.
#[derive(Debug, Default)]
pub(crate) struct BulkCache {
    /// Quoted table and columns described.
    key: Option<(String, Vec<String>)>,
    /// The columns, quoted for the load.
    quoted: Vec<String>,
    /// How each column loads; `None` when one can't, so plain inserts
    /// write every batch.
    columns: Option<Vec<Column>>,
}

/// Bulk loads the `rows` rows of `cols` into `columns` of `target`
/// (quoted); `None`, having sent nothing, when the batch must go through
/// plain inserts instead. Returns the rows written.
///
/// # Errors
/// The server can't describe the table or refuses the load.
pub(crate) async fn write(
    c: &mut SqlServerClient,
    target: &str,
    columns: &[String],
    cols: &Cols<'_>,
    cache: &mut BulkCache,
    rows: usize,
) -> Result<Option<u64>, tiberius::error::Error> {
    if cache
        .key
        .as_ref()
        .is_none_or(|(t, c)| t != target || c != columns)
    {
        cache.quoted = columns
            .iter()
            .map(|n| Dialect::Sqlserver.quote(n))
            .collect();
        let names: Vec<&str> = cache.quoted.iter().map(String::as_str).collect();
        let meta = c.column_metadata(target, &names).await?;
        cache.columns = (meta.len() == columns.len())
            .then(|| meta.iter().map(|m| column(&m.base)).collect())
            .flatten();
        cache.key = Some((target.to_owned(), columns.to_vec()));
    }
    let Some(to) = cache.columns.as_deref() else {
        return Ok(None);
    };
    if rows == 0 {
        return Ok(Some(0));
    }
    if !loadable(cols, to, rows) {
        return Ok(None);
    }
    let names: Vec<&str> = cache.quoted.iter().map(String::as_str).collect();
    let options: SqlBulkCopyOptions = SqlBulkCopyOption::CheckConstraints
        | SqlBulkCopyOption::KeepNulls
        | SqlBulkCopyOption::FireTriggers;
    let mut load = c
        .bulk_insert_with_options(target, &names, options, &[])
        .await?;
    for r in 0..rows {
        let mut row = TokenRow::with_capacity(to.len());
        for (col, t) in cols.0.iter().zip(to) {
            // Every value was checked by `loadable` above.
            row.push(value(col, *t, r).unwrap_or_else(|| null(t.kind)));
        }
        load.send(row).await?;
    }
    load.finalize().await?;
    Ok(Some(u64::try_from(rows).unwrap_or(u64::MAX)))
}
