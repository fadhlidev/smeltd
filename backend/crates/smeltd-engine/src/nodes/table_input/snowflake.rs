//! Reading a query result from Snowflake's SQL API.
//!
//! The result comes as JSON text, in partitions fetched one after the
//! other, with its column types (`rowType`) up front. Each value is read
//! exactly into its smeltd type; a value that would lose something fails
//! instead: integers beyond 64 bits, decimals or times finer than smeltd
//! keeps.

use std::fmt::Write as _;

use arrow_array::types::Decimal128Type;
use arrow_cast::parse::parse_decimal;
use smeltd_core::{Diagnostic, ValueType};

use super::batch::{Batch, Cell, Sink, rescale, unreadable};
use super::read::{query_failed, sql_key};
use crate::connections::snowflake::{Client, Error, RowType, unreachable};
use crate::types::DECIMAL_PRECISION;

/// How a column's values arrive, by the `type` of its `rowType`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    /// `fixed` without digits after the point: an integer.
    Integer,
    /// `fixed` with this many digits after the point.
    Decimal(i8),
    /// `real`.
    Float,
    /// `text`.
    Text,
    /// `boolean`: `true` or `false`.
    Boolean,
    /// `date`: days since 1970-01-01.
    Date,
    /// `time`: seconds since midnight, with nanoseconds after the point.
    Time,
    /// `timestamp_ntz`/`timestamp_ltz`: seconds since the epoch, with
    /// nanoseconds after the point.
    Timestamp,
    /// `timestamp_tz`: as [`Kind::Timestamp`] (UTC), then a space and the
    /// offset in minutes plus 1440.
    TimestampTz,
    /// `binary`: hex.
    Binary,
    /// `variant`, `object`, `array`: JSON text.
    Json,
}

impl Kind {
    /// The kind of column `c` and the smeltd type it reads as; `None` when
    /// smeltd has no type for it.
    fn of(c: &RowType) -> Option<(Self, ValueType)> {
        Some(match c.kind.as_str() {
            "fixed" => match c.scale.unwrap_or(0) {
                0 => (Self::Integer, ValueType::Integer),
                s => (Self::Decimal(i8::try_from(s).ok()?), ValueType::BigNumber),
            },
            "real" => (Self::Float, ValueType::Number),
            "text" => (Self::Text, ValueType::String),
            "boolean" => (Self::Boolean, ValueType::Boolean),
            "date" => (Self::Date, ValueType::Date),
            "time" => (Self::Time, ValueType::String),
            "timestamp_ntz" | "timestamp_ltz" => (Self::Timestamp, ValueType::Timestamp),
            "timestamp_tz" => (Self::TimestampTz, ValueType::Timestamp),
            "binary" => (Self::Binary, ValueType::Binary),
            "variant" | "object" | "array" => (Self::Json, ValueType::Json),
            _ => return None,
        })
    }
}

/// Nanoseconds of `secs.nanos` text (sign in front, nine digits after the
/// point at most).
///
/// # Errors
/// Text that isn't such a number.
fn nanos(text: &str) -> Result<i128, String> {
    parse_decimal::<Decimal128Type>(text, DECIMAL_PRECISION, 9).map_err(|e| e.to_string())
}

/// Microseconds of `secs.nanos` text.
///
/// # Errors
/// Not such a number, finer than a microsecond, or out of range.
fn micros(text: &str) -> Result<i64, String> {
    let n = nanos(text)?;
    if n % 1000 != 0 {
        return Err("the value has more digits than microseconds; round it in the query".into());
    }
    i64::try_from(n / 1000).map_err(|_| "the value is out of range".to_owned())
}

/// The cell of `text`, of a column of `kind`. `buf` holds text made for it
/// (times), `bytes` the bytes decoded for it.
///
/// # Errors
/// A value that doesn't fit its smeltd type, or isn't what the SQL API
/// sends for its kind.
fn cell<'a>(
    kind: Kind,
    text: &'a str,
    buf: &'a mut String,
    bytes: &'a mut Vec<u8>,
) -> Result<Cell<'a>, String> {
    let bad = |e: &dyn std::fmt::Display| format!("{e}: {text:?}");
    Ok(match kind {
        Kind::Integer => Cell::Int(text.parse().map_err(|_| {
            format!("the value {text} doesn't fit a 64-bit integer; cast it in the query")
        })?),
        Kind::Decimal(s) => {
            let v =
                parse_decimal::<Decimal128Type>(text, DECIMAL_PRECISION, s).map_err(|e| bad(&e))?;
            Cell::Decimal(rescale(v, s.unsigned_abs())?)
        }
        Kind::Float => Cell::Float(text.parse().map_err(|e| bad(&e))?),
        Kind::Text | Kind::Json => Cell::Text(text),
        Kind::Boolean => Cell::Bool(match text {
            "true" | "1" => true,
            "false" | "0" => false,
            _ => return Err(bad(&"not a boolean")),
        }),
        Kind::Date => Cell::Date(text.parse().map_err(|e| bad(&e))?),
        Kind::Time => {
            let n = nanos(text)?;
            let secs = u32::try_from(n.div_euclid(1_000_000_000)).map_err(|e| bad(&e))?;
            let frac = u32::try_from(n.rem_euclid(1_000_000_000)).map_err(|e| bad(&e))?;
            let t = chrono::NaiveTime::from_num_seconds_from_midnight_opt(secs, frac)
                .ok_or_else(|| bad(&"not a time of day"))?;
            buf.clear();
            let _ = write!(buf, "{t}");
            Cell::Text(buf)
        }
        Kind::Timestamp => Cell::Timestamp(micros(text)?),
        Kind::TimestampTz => {
            let utc = text.split_once(' ').map_or(text, |(t, _)| t);
            Cell::Timestamp(micros(utc)?)
        }
        Kind::Binary => {
            bytes.clear();
            bytes.resize(text.len() / 2, 0);
            hex::decode_to_slice(text, bytes).map_err(|e| bad(&e))?;
            Cell::Bytes(bytes)
        }
    })
}

/// The problem for a query that failed: unreachable server or refusal.
fn failed(e: &Error) -> Diagnostic {
    if unreachable(e) {
        Diagnostic::error("The database could not be reached.")
            .with_detail(e.to_string())
            .at_path(sql_key())
    } else {
        query_failed(e)
    }
}

/// Runs `sql` and hands its rows to `sink` in batches, typed as smeltd
/// types them, fetching partition after partition. Stops early, without
/// an error, once the sink no longer listens.
///
/// # Errors
/// The server refuses the query, a column can't be read, or a value
/// doesn't fit its smeltd type.
pub(crate) async fn read(
    client: &Client,
    sql: &str,
    sink: &mut impl Sink,
) -> Result<(), Diagnostic> {
    let mut rows = client.run(sql, &[]).await.map_err(|e| failed(&e))?;
    let mut kinds = Vec::with_capacity(rows.columns.len());
    let mut columns = Vec::with_capacity(rows.columns.len());
    for c in &rows.columns {
        let (kind, ty) = Kind::of(c).ok_or_else(|| unreadable(&c.name, &c.kind, &sql_key()))?;
        kinds.push(kind);
        columns.push((c.name.clone(), ty));
    }
    let mut batch = Batch::new(columns, &sql_key())?;
    let (mut n, mut buf, mut bytes) = (0_u64, String::new(), Vec::new());
    let mut part = std::mem::take(&mut rows.first);
    let mut next = 1;
    loop {
        for row in &part {
            n += 1;
            for (i, (kind, value)) in kinds.iter().zip(row).enumerate() {
                let c = match value {
                    None => Cell::Null,
                    Some(v) => {
                        cell(*kind, v, &mut buf, &mut bytes).map_err(|e| batch.bad(i, n, e))?
                    }
                };
                batch.push(i, n, c)?;
            }
            batch.end_row();
            if !batch.send_full(sink).await? {
                return Ok(());
            }
        }
        if next >= rows.partitions {
            return batch.send_rest(sink).await;
        }
        part = client
            .partition(&rows, next)
            .await
            .map_err(|e| failed(&e))?;
        next += 1;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A `rowType` of `kind` with `scale`.
    fn col(kind: &str, scale: Option<u32>) -> RowType {
        RowType {
            name: "c".into(),
            kind: kind.into(),
            precision: None,
            scale,
        }
    }

    /// Reads `text` as `kind`, the cell shown as debug text.
    fn read_as(kind: Kind, text: &str) -> Result<String, String> {
        let (mut buf, mut bytes) = (String::new(), Vec::new());
        cell(kind, text, &mut buf, &mut bytes).map(|c| format!("{c:?}"))
    }

    #[test]
    fn kinds_map_to_types() {
        let cases = [
            ("fixed", Some(0), Kind::Integer, ValueType::Integer),
            ("fixed", None, Kind::Integer, ValueType::Integer),
            ("fixed", Some(2), Kind::Decimal(2), ValueType::BigNumber),
            ("real", None, Kind::Float, ValueType::Number),
            ("text", None, Kind::Text, ValueType::String),
            ("boolean", None, Kind::Boolean, ValueType::Boolean),
            ("date", None, Kind::Date, ValueType::Date),
            ("time", Some(9), Kind::Time, ValueType::String),
            (
                "timestamp_ntz",
                Some(9),
                Kind::Timestamp,
                ValueType::Timestamp,
            ),
            (
                "timestamp_ltz",
                Some(9),
                Kind::Timestamp,
                ValueType::Timestamp,
            ),
            (
                "timestamp_tz",
                Some(9),
                Kind::TimestampTz,
                ValueType::Timestamp,
            ),
            ("binary", None, Kind::Binary, ValueType::Binary),
            ("variant", None, Kind::Json, ValueType::Json),
            ("object", None, Kind::Json, ValueType::Json),
            ("array", None, Kind::Json, ValueType::Json),
        ];
        for (kind, scale, k, t) in cases {
            assert_eq!(Kind::of(&col(kind, scale)), Some((k, t)), "{kind}");
        }
        assert_eq!(Kind::of(&col("geography", None)), None);
        assert_eq!(Kind::of(&col("fixed", Some(300))), None);
    }

    #[test]
    fn reads_numbers() {
        assert_eq!(
            read_as(Kind::Integer, "-42").expect("test value"),
            "Int(-42)"
        );
        assert!(
            read_as(Kind::Integer, "99999999999999999999")
                .expect_err("test value")
                .contains("64-bit")
        );
        assert_eq!(
            read_as(Kind::Decimal(2), "-1.25").expect("test value"),
            format!("Decimal({})", -125 * 10_i128.pow(8))
        );
        assert!(read_as(Kind::Decimal(2), "x").is_err());
        assert!(
            read_as(Kind::Decimal(12), "0.000000000001")
                .expect_err("test value")
                .contains("digits after the point")
        );
        assert_eq!(
            read_as(Kind::Float, "1.5").expect("test value"),
            "Float(1.5)"
        );
        assert_eq!(
            read_as(Kind::Float, "inf").expect("test value"),
            "Float(inf)"
        );
        assert!(read_as(Kind::Float, "one").is_err());
    }

    #[test]
    fn reads_booleans_and_text() {
        assert_eq!(
            read_as(Kind::Boolean, "true").expect("test value"),
            "Bool(true)"
        );
        assert_eq!(
            read_as(Kind::Boolean, "0").expect("test value"),
            "Bool(false)"
        );
        assert!(read_as(Kind::Boolean, "yes").is_err());
        assert_eq!(read_as(Kind::Text, "é").expect("test value"), "Text(\"é\")");
        assert_eq!(
            read_as(Kind::Json, "{\"a\": 1}").expect("test value"),
            "Text(\"{\\\"a\\\": 1}\")"
        );
    }

    #[test]
    fn reads_dates_and_times() {
        assert_eq!(read_as(Kind::Date, "-1").expect("test value"), "Date(-1)");
        assert!(read_as(Kind::Date, "x").is_err());
        assert_eq!(
            read_as(Kind::Time, "3723.500000000").expect("test value"),
            "Text(\"01:02:03.500\")"
        );
        assert_eq!(
            read_as(Kind::Time, "0").expect("test value"),
            "Text(\"00:00:00\")"
        );
        assert!(read_as(Kind::Time, "-1").is_err());
        assert!(read_as(Kind::Time, "86400.5").is_err());
        assert_eq!(
            read_as(Kind::Timestamp, "-0.500000000").expect("test value"),
            "Timestamp(-500000)"
        );
        assert!(
            read_as(Kind::Timestamp, "1.000000001")
                .expect_err("test value")
                .contains("microseconds")
        );
        assert!(
            read_as(Kind::Timestamp, "99999999999999999999999")
                .expect_err("test value")
                .contains("range")
        );
        assert_eq!(
            read_as(Kind::TimestampTz, "1.250000000 1500").expect("test value"),
            "Timestamp(1250000)"
        );
        assert_eq!(
            read_as(Kind::TimestampTz, "2").expect("test value"),
            "Timestamp(2000000)"
        );
    }

    #[test]
    fn reads_binary() {
        assert_eq!(
            read_as(Kind::Binary, "00FF").expect("test value"),
            "Bytes([0, 255])"
        );
        assert_eq!(read_as(Kind::Binary, "").expect("test value"), "Bytes([])");
        assert!(read_as(Kind::Binary, "0G").is_err());
        assert!(read_as(Kind::Binary, "ABC").is_err());
    }
}
