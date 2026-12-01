//! Reading a query result from BigQuery's REST API.
//!
//! The result comes as JSON, page after page, with its columns (`schema`)
//! up front; scalar values arrive as text. Each value is read exactly into
//! its smeltd type; a value that would lose something fails instead:
//! decimals beyond smeltd's digits, timestamps finer than a microsecond.
//! Lists and records read as JSON, their values kept as BigQuery's text.

use std::fmt::Write as _;

use arrow_array::types::Decimal128Type;
use arrow_cast::parse::parse_decimal;
use base64::prelude::{BASE64_STANDARD, Engine as _};
use chrono::{NaiveDate, NaiveDateTime};
use serde_json::{Map, Value};
use smeltd_core::{Diagnostic, ValueType};

use super::batch::{Batch, Cell, Sink, days, rescale, unreadable};
use super::read::{query_failed, sql_key};
use crate::connections::bigquery::{Client, Error, Field, unreachable};
use crate::types::DECIMAL_PRECISION;

/// How a column's values arrive, by the `type` and `mode` of its field.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    /// `INTEGER`.
    Integer,
    /// `FLOAT`: also `NaN`, `Infinity`, `-Infinity`.
    Float,
    /// `NUMERIC`/`BIGNUMERIC`: decimal text.
    Decimal,
    /// `BOOLEAN`: `true` or `false`.
    Boolean,
    /// `STRING`, `TIME`, `GEOGRAPHY`, `INTERVAL`: text as it is.
    Text,
    /// `JSON`: JSON text.
    Json,
    /// `BYTES`: base64.
    Bytes,
    /// `DATE`: `YYYY-MM-DD`.
    Date,
    /// `DATETIME`: `YYYY-MM-DDTHH:MM:SS[.ffffff]`, read as UTC.
    Datetime,
    /// `TIMESTAMP`: microseconds since the epoch (or seconds with a
    /// fraction, from servers that ignore `useInt64Timestamp`).
    Timestamp,
    /// A `REPEATED` or `RECORD` column: nested cells, made into JSON.
    Nested,
}

impl Kind {
    /// The kind and smeltd type of column `f`, or `None` when it has none.
    fn of(f: &Field) -> Option<(Self, ValueType)> {
        if f.repeated() || matches!(f.kind.as_str(), "RECORD" | "STRUCT") {
            return Some((Self::Nested, ValueType::Json));
        }
        Some(match f.kind.as_str() {
            "INTEGER" | "INT64" => (Self::Integer, ValueType::Integer),
            "FLOAT" | "FLOAT64" => (Self::Float, ValueType::Number),
            "NUMERIC" | "BIGNUMERIC" => (Self::Decimal, ValueType::BigNumber),
            "BOOLEAN" | "BOOL" => (Self::Boolean, ValueType::Boolean),
            "STRING" | "TIME" | "GEOGRAPHY" | "INTERVAL" => (Self::Text, ValueType::String),
            "JSON" => (Self::Json, ValueType::Json),
            "BYTES" => (Self::Bytes, ValueType::Binary),
            "DATE" => (Self::Date, ValueType::Date),
            "DATETIME" => (Self::Datetime, ValueType::Timestamp),
            "TIMESTAMP" => (Self::Timestamp, ValueType::Timestamp),
            _ => return None,
        })
    }
}

/// The big_number of decimal `text`, exact.
///
/// # Errors
/// Not a decimal, or more digits than smeltd keeps.
fn decimal(text: &str) -> Result<i128, String> {
    let scale = text.split_once('.').map_or(0, |(_, f)| f.len());
    let scale = i8::try_from(scale)
        .ok()
        .filter(|s| *s <= 76)
        .ok_or_else(|| format!("the value has too many digits: {text:?}"))?;
    let v = parse_decimal::<Decimal128Type>(text, DECIMAL_PRECISION, scale).map_err(|_| {
        format!("the value {text} has more than {DECIMAL_PRECISION} digits; cast it in the query")
    })?;
    rescale(v, scale.unsigned_abs())
}

/// Microseconds since the epoch of a `TIMESTAMP` value.
///
/// # Errors
/// Not such a number, finer than a microsecond, or out of range.
fn timestamp(text: &str) -> Result<i64, String> {
    if let Ok(us) = text.parse::<i64>() {
        return Ok(us);
    }
    let (secs, frac) = text.split_once('.').unwrap_or((text, ""));
    let secs: i64 = secs
        .parse()
        .map_err(|_| format!("not a timestamp: {text:?}"))?;
    if frac.len() > 6 || !frac.bytes().all(|b| b.is_ascii_digit()) {
        return Err("the value has more digits than microseconds; round it in the query".into());
    }
    let frac: i64 = format!("{frac:0<6}").parse().unwrap_or(0);
    secs.checked_mul(1_000_000)
        .and_then(|s| {
            if text.starts_with('-') {
                s.checked_sub(frac)
            } else {
                s.checked_add(frac)
            }
        })
        .ok_or_else(|| "the value is out of range".to_owned())
}

/// The cell of `text`, of a column of `kind` (not nested). `bytes` holds
/// the bytes decoded for it.
///
/// # Errors
/// A value that doesn't fit its smeltd type, or isn't what the REST API
/// sends for its kind.
fn cell<'a>(kind: Kind, text: &'a str, bytes: &'a mut Vec<u8>) -> Result<Cell<'a>, String> {
    let bad = |e: &dyn std::fmt::Display| format!("{e}: {text:?}");
    Ok(match kind {
        Kind::Integer => Cell::Int(text.parse().map_err(|_| {
            format!("the value {text} doesn't fit a 64-bit integer; cast it in the query")
        })?),
        Kind::Float => Cell::Float(text.parse().map_err(|e| bad(&e))?),
        Kind::Decimal => Cell::Decimal(decimal(text)?),
        Kind::Boolean => Cell::Bool(match text {
            "true" => true,
            "false" => false,
            _ => return Err(bad(&"not a boolean")),
        }),
        Kind::Text | Kind::Json | Kind::Nested => Cell::Text(text),
        Kind::Bytes => {
            bytes.clear();
            BASE64_STANDARD
                .decode_vec(text, bytes)
                .map_err(|e| bad(&e))?;
            Cell::Bytes(bytes)
        }
        Kind::Date => Cell::Date(days(
            NaiveDate::parse_from_str(text, "%Y-%m-%d").map_err(|e| bad(&e))?,
        )),
        Kind::Datetime => {
            let t = NaiveDateTime::parse_from_str(text, "%Y-%m-%dT%H:%M:%S%.f")
                .or_else(|_| NaiveDateTime::parse_from_str(text, "%Y-%m-%d %H:%M:%S%.f"))
                .map_err(|e| bad(&e))?;
            let utc = t.and_utc();
            if utc.timestamp_subsec_nanos() % 1000 != 0 {
                return Err(
                    "the value has more digits than microseconds; round it in the query".into(),
                );
            }
            Cell::Timestamp(utc.timestamp_micros())
        }
        Kind::Timestamp => Cell::Timestamp(timestamp(text)?),
    })
}

/// The nested value `v` of column `f` as plain JSON: lists as arrays,
/// records as objects by field name, scalars as BigQuery's text.
fn plain(f: &Field, v: &Value) -> Value {
    if f.repeated() {
        let item = Field {
            mode: None,
            ..f.clone()
        };
        let items = v.as_array().map_or(&[][..], Vec::as_slice);
        return Value::Array(
            items
                .iter()
                .map(|c| plain(&item, c.get("v").unwrap_or(&Value::Null)))
                .collect(),
        );
    }
    match v.get("f").and_then(Value::as_array) {
        Some(cells) if !f.fields.is_empty() => {
            let mut obj = Map::new();
            for (sub, c) in f.fields.iter().zip(cells) {
                obj.insert(
                    sub.name.clone(),
                    plain(sub, c.get("v").unwrap_or(&Value::Null)),
                );
            }
            Value::Object(obj)
        }
        _ => v.clone(),
    }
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
/// types them, fetching page after page. Stops early, without an error,
/// once the sink no longer listens.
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
    let fields = rows.columns.clone();
    let mut kinds = Vec::with_capacity(fields.len());
    let mut columns = Vec::with_capacity(fields.len());
    for f in &fields {
        let (kind, ty) = Kind::of(f).ok_or_else(|| unreadable(&f.name, &f.kind, &sql_key()))?;
        kinds.push(kind);
        columns.push((f.name.clone(), ty));
    }
    let mut batch = Batch::new(columns, &sql_key())?;
    let (mut n, mut buf, mut bytes) = (0_u64, String::new(), Vec::new());
    loop {
        for row in &rows.page {
            n += 1;
            for (i, (kind, value)) in kinds.iter().zip(row).enumerate() {
                let c = match (kind, value) {
                    (_, Value::Null) => Cell::Null,
                    (Kind::Nested, v) => {
                        buf.clear();
                        // Writing to a String can't fail.
                        let _ = write!(buf, "{}", plain(&fields[i], v));
                        Cell::Text(&buf)
                    }
                    (_, Value::String(s)) => {
                        cell(*kind, s, &mut bytes).map_err(|e| batch.bad(i, n, e))?
                    }
                    (_, v) => return Err(batch.bad(i, n, format!("not a value: {v}"))),
                };
                batch.push(i, n, c)?;
            }
            batch.end_row();
            if !batch.send_full(sink).await? {
                return Ok(());
            }
        }
        if !client.next_page(&mut rows).await.map_err(|e| failed(&e))? {
            return batch.send_rest(sink).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    /// A field of `kind` in `mode`, with `fields`.
    fn field(name: &str, kind: &str, mode: Option<&str>, fields: Vec<Field>) -> Field {
        Field {
            name: name.into(),
            kind: kind.into(),
            mode: mode.map(Into::into),
            fields,
            precision: None,
            scale: None,
            max_length: None,
        }
    }

    /// Reads `text` as `kind`, the cell shown as debug text.
    fn read_as(kind: Kind, text: &str) -> Result<String, String> {
        let mut bytes = Vec::new();
        cell(kind, text, &mut bytes).map(|c| format!("{c:?}"))
    }

    #[test]
    fn kinds_map_to_types() {
        let cases = [
            ("INTEGER", Kind::Integer, ValueType::Integer),
            ("FLOAT", Kind::Float, ValueType::Number),
            ("NUMERIC", Kind::Decimal, ValueType::BigNumber),
            ("BIGNUMERIC", Kind::Decimal, ValueType::BigNumber),
            ("BOOLEAN", Kind::Boolean, ValueType::Boolean),
            ("STRING", Kind::Text, ValueType::String),
            ("TIME", Kind::Text, ValueType::String),
            ("GEOGRAPHY", Kind::Text, ValueType::String),
            ("JSON", Kind::Json, ValueType::Json),
            ("BYTES", Kind::Bytes, ValueType::Binary),
            ("DATE", Kind::Date, ValueType::Date),
            ("DATETIME", Kind::Datetime, ValueType::Timestamp),
            ("TIMESTAMP", Kind::Timestamp, ValueType::Timestamp),
            ("RECORD", Kind::Nested, ValueType::Json),
        ];
        for (k, kind, ty) in cases {
            assert_eq!(
                Kind::of(&field("c", k, None, vec![])),
                Some((kind, ty)),
                "{k}"
            );
        }
        assert_eq!(
            Kind::of(&field("c", "INTEGER", Some("REPEATED"), vec![])),
            Some((Kind::Nested, ValueType::Json))
        );
        assert_eq!(Kind::of(&field("c", "RANGE", None, vec![])), None);
    }

    #[test]
    fn reads_scalars_exactly() {
        assert_eq!(read_as(Kind::Integer, "-7").expect("reads"), "Int(-7)");
        assert!(read_as(Kind::Integer, "99999999999999999999").is_err());
        assert_eq!(read_as(Kind::Float, "1.5").expect("reads"), "Float(1.5)");
        assert_eq!(
            read_as(Kind::Float, "-Infinity").expect("reads"),
            "Float(-inf)"
        );
        assert!(read_as(Kind::Float, "x").is_err());
        assert_eq!(
            read_as(Kind::Decimal, "12.5").expect("reads"),
            "Decimal(125000000000)"
        );
        assert_eq!(
            read_as(Kind::Decimal, "-3").expect("reads"),
            "Decimal(-30000000000)"
        );
        assert!(read_as(Kind::Decimal, "0.12345678901").is_err());
        assert!(read_as(Kind::Decimal, &"9".repeat(40)).is_err());
        assert_eq!(read_as(Kind::Boolean, "true").expect("reads"), "Bool(true)");
        assert!(read_as(Kind::Boolean, "yes").is_err());
        assert_eq!(
            read_as(Kind::Text, "10:11:12.5").expect("reads"),
            "Text(\"10:11:12.5\")"
        );
        assert_eq!(
            read_as(Kind::Bytes, "AAH/").expect("reads"),
            "Bytes([0, 1, 255])"
        );
        assert!(read_as(Kind::Bytes, "!!").is_err());
        assert_eq!(read_as(Kind::Date, "1970-01-02").expect("reads"), "Date(1)");
        assert!(read_as(Kind::Date, "2024-13-01").is_err());
        assert_eq!(
            read_as(Kind::Datetime, "1970-01-01T00:00:01.5").expect("reads"),
            "Timestamp(1500000)"
        );
        assert!(read_as(Kind::Datetime, "1970-01-01T00:00:01.0000001").is_err());
        assert!(read_as(Kind::Datetime, "nope").is_err());
        assert_eq!(
            read_as(Kind::Timestamp, "1704164645123456").expect("reads"),
            "Timestamp(1704164645123456)"
        );
        assert_eq!(
            read_as(Kind::Timestamp, "1704164645.5").expect("reads"),
            "Timestamp(1704164645500000)"
        );
        assert_eq!(
            read_as(Kind::Timestamp, "-1.5").expect("reads"),
            "Timestamp(-1500000)"
        );
        assert_eq!(
            read_as(Kind::Timestamp, "-0.5").expect("reads"),
            "Timestamp(-500000)"
        );
        assert!(read_as(Kind::Timestamp, "1.1234567").is_err());
        assert!(read_as(Kind::Timestamp, "x.1").is_err());
        assert!(read_as(Kind::Timestamp, "99999999999999999.1").is_err());
    }

    #[test]
    fn nested_values_become_json() {
        let list = field("l", "INTEGER", Some("REPEATED"), vec![]);
        assert_eq!(
            plain(&list, &json!([{"v": "1"}, {"v": null}])),
            json!(["1", null])
        );
        assert_eq!(plain(&list, &json!("x")), json!([]));
        let rec = field(
            "r",
            "RECORD",
            None,
            vec![
                field("a", "STRING", None, vec![]),
                field("b", "INTEGER", Some("REPEATED"), vec![]),
            ],
        );
        assert_eq!(
            plain(&rec, &json!({"f": [{"v": "x"}, {"v": [{"v": "2"}]}]})),
            json!({"a": "x", "b": ["2"]})
        );
        assert_eq!(plain(&rec, &json!("raw")), json!("raw"));
    }
}
