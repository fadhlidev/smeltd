//! Columns of a query result: the type each column becomes and the builder
//! collecting its values, one batch at a time.

use std::sync::Arc;

use arrow_array::builder::{
    BinaryBuilder, BooleanBuilder, Date32Builder, Decimal128Builder, Float64Builder, Int64Builder,
    StringBuilder, TimestampMicrosecondBuilder,
};
use arrow_array::types::{Decimal128Type, DecimalType as _};
use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::{Schema, SchemaRef};
use chrono::{DateTime, Datelike, NaiveDate, NaiveDateTime, Utc};
use smeltd_core::{Diagnostic, KeyPath, ValueType};
use sqlx::postgres::{PgColumn, PgRow, PgValueRef, Postgres};
use sqlx::types::{BigDecimal, JsonRawValue, Uuid};
use sqlx::{Column, Decode, Row, TypeInfo};

use crate::nodes::file_read::arrow_problem;
use crate::pipeline::BATCH_ROWS;
use crate::types::{self, DECIMAL_PRECISION, DEFAULT_SCALE};

/// Days from 0001-01-01 (day 1 of the common era) to 1970-01-01, the day
/// Arrow dates count from.
const EPOCH_DAYS_FROM_CE: i32 = 719_163;

/// How one column's values are read, by its database type.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Kind {
    /// `int2`.
    Int2,
    /// `int4`.
    Int4,
    /// `int8`.
    Int8,
    /// `float4`.
    Float4,
    /// `float8`.
    Float8,
    /// `bool`.
    Bool,
    /// `text`, `varchar`, `char` and `name`.
    Text,
    /// `uuid`, written as lowercase hyphenated text.
    Uuid,
    /// `json` and `jsonb`, as the JSON text.
    Json,
    /// `numeric`.
    Numeric,
    /// `date`.
    Date,
    /// `timestamp` (no zone; taken as UTC).
    Timestamp,
    /// `timestamptz`.
    TimestampTz,
    /// `bytea`.
    Bytes,
}

impl Kind {
    /// The kind for a type name as the driver reports it (`INT4`), or
    /// `None` for types the node doesn't read.
    pub(super) fn of(type_name: &str) -> Option<Self> {
        Some(match type_name {
            "INT2" => Self::Int2,
            "INT4" => Self::Int4,
            "INT8" => Self::Int8,
            "FLOAT4" => Self::Float4,
            "FLOAT8" => Self::Float8,
            "BOOL" => Self::Bool,
            "TEXT" | "VARCHAR" | "CHAR" | "NAME" => Self::Text,
            "UUID" => Self::Uuid,
            "JSON" | "JSONB" => Self::Json,
            "NUMERIC" => Self::Numeric,
            "DATE" => Self::Date,
            "TIMESTAMP" => Self::Timestamp,
            "TIMESTAMPTZ" => Self::TimestampTz,
            "BYTEA" => Self::Bytes,
            _ => return None,
        })
    }

    /// The smeltd type the column's values get.
    pub(super) fn value_type(self) -> ValueType {
        match self {
            Self::Int2 | Self::Int4 | Self::Int8 => ValueType::Integer,
            Self::Float4 | Self::Float8 => ValueType::Number,
            Self::Bool => ValueType::Boolean,
            Self::Text | Self::Uuid => ValueType::String,
            Self::Json => ValueType::Json,
            Self::Numeric => ValueType::BigNumber,
            Self::Date => ValueType::Date,
            Self::Timestamp | Self::TimestampTz => ValueType::Timestamp,
            Self::Bytes => ValueType::Binary,
        }
    }
}

/// A builder per column kind.
enum Builder {
    /// Integers.
    Int(Int64Builder),
    /// Floating point numbers.
    Float(Float64Builder),
    /// Booleans.
    Bool(BooleanBuilder),
    /// Text, uuids and JSON.
    Text(StringBuilder),
    /// Exact decimals at [`DEFAULT_SCALE`].
    Decimal(Decimal128Builder),
    /// Dates.
    Date(Date32Builder),
    /// Timestamps in microseconds, UTC.
    Timestamp(TimestampMicrosecondBuilder),
    /// Bytes.
    Bytes(BinaryBuilder),
}

/// The columns of a result and the values read so far into the batch
/// being built.
pub(super) struct Columns {
    /// Kind of each column, in order.
    kinds: Vec<Kind>,
    /// Column names, for messages.
    names: Vec<String>,
    /// One builder per column.
    builders: Vec<Builder>,
    /// Schema of every batch.
    schema: SchemaRef,
    /// Records in the batch being built.
    rows: usize,
}

impl Columns {
    /// Columns for the result described by `columns`.
    ///
    /// # Errors
    /// A column of a type the node can't read, or two columns with one
    /// name; both pointed at `sql`.
    pub(super) fn new(columns: &[PgColumn]) -> Result<Self, Diagnostic> {
        let at = || KeyPath::root().key("sql");
        let mut kinds = Vec::with_capacity(columns.len());
        let mut names: Vec<String> = Vec::with_capacity(columns.len());
        for c in columns {
            let name = c.name();
            let ty = c.type_info().name();
            let kind = Kind::of(ty).ok_or_else(|| {
                Diagnostic::error(format!(
                    "Column \"{name}\" has the type {}, which can't be read. Cast it in the query, e.g. \"{name}::text\".",
                    ty.to_lowercase()
                ))
                .at_path(at())
            })?;
            if names.iter().any(|n| n == name) {
                return Err(Diagnostic::error(format!(
                    "Two columns are named \"{name}\". Give one of them another name with \"AS\"."
                ))
                .at_path(at()));
            }
            kinds.push(kind);
            names.push(name.to_owned());
        }
        let schema = Arc::new(Schema::new(
            kinds
                .iter()
                .zip(&names)
                .map(|(k, n)| types::field(n, k.value_type(), Some(DEFAULT_SCALE)))
                .collect::<Vec<_>>(),
        ));
        let builders = kinds.iter().map(|k| builder(*k)).collect();
        Ok(Self {
            kinds,
            names,
            builders,
            schema,
            rows: 0,
        })
    }

    /// Records in the batch being built.
    pub(super) fn len(&self) -> usize {
        self.rows
    }

    /// Adds the values of `row`, record number `n` of the result
    /// (counted from 1, for messages).
    ///
    /// # Errors
    /// A value the driver can't decode, or a `numeric` that doesn't fit a
    /// big_number without rounding.
    pub(super) fn push(&mut self, row: &PgRow, n: u64) -> Result<(), Diagnostic> {
        for (i, (kind, b)) in self.kinds.iter().zip(&mut self.builders).enumerate() {
            let bad = |detail: String| {
                Diagnostic::error(format!(
                    "Column \"{}\" of record {n} could not be read.",
                    self.names[i]
                ))
                .with_detail(detail)
            };
            let value = row.try_get_raw(i).map_err(|e| bad(e.to_string()))?;
            append(*kind, b, value).map_err(bad)?;
        }
        self.rows += 1;
        Ok(())
    }

    /// The batch of the records added since the last one; the builders
    /// start over empty.
    ///
    /// # Errors
    /// Only on a bug: the columns are built to match the schema.
    pub(super) fn finish(&mut self) -> Result<RecordBatch, Diagnostic> {
        let arrays: Vec<ArrayRef> = self.builders.iter_mut().map(finish).collect();
        self.rows = 0;
        RecordBatch::try_new(self.schema.clone(), arrays).map_err(arrow_problem)
    }
}

/// An empty builder for `kind`, sized for a full batch.
fn builder(kind: Kind) -> Builder {
    let n = BATCH_ROWS;
    match kind {
        Kind::Int2 | Kind::Int4 | Kind::Int8 => Builder::Int(Int64Builder::with_capacity(n)),
        Kind::Float4 | Kind::Float8 => Builder::Float(Float64Builder::with_capacity(n)),
        Kind::Bool => Builder::Bool(BooleanBuilder::with_capacity(n)),
        Kind::Text | Kind::Uuid | Kind::Json => {
            Builder::Text(StringBuilder::with_capacity(n, n * 16))
        }
        Kind::Numeric => Builder::Decimal(
            Decimal128Builder::with_capacity(n)
                .with_data_type(types::data_type(ValueType::BigNumber, Some(DEFAULT_SCALE))),
        ),
        Kind::Date => Builder::Date(Date32Builder::with_capacity(n)),
        Kind::Timestamp | Kind::TimestampTz => Builder::Timestamp(
            TimestampMicrosecondBuilder::with_capacity(n).with_timezone(types::TIMESTAMP_TZ),
        ),
        Kind::Bytes => Builder::Bytes(BinaryBuilder::with_capacity(n, n * 16)),
    }
}

/// The array of the values in `b`, leaving it empty.
fn finish(b: &mut Builder) -> ArrayRef {
    match b {
        Builder::Int(b) => Arc::new(b.finish()),
        Builder::Float(b) => Arc::new(b.finish()),
        Builder::Bool(b) => Arc::new(b.finish()),
        Builder::Text(b) => Arc::new(b.finish()),
        Builder::Decimal(b) => Arc::new(b.finish()),
        Builder::Date(b) => Arc::new(b.finish()),
        Builder::Timestamp(b) => Arc::new(b.finish()),
        Builder::Bytes(b) => Arc::new(b.finish()),
    }
}

/// Decodes `v` as a `T`, `None` for SQL null.
fn get<'r, T: Decode<'r, Postgres>>(v: PgValueRef<'r>) -> Result<Option<T>, String> {
    <Option<T> as Decode<'r, Postgres>>::decode(v).map_err(|e| e.to_string())
}

/// Appends value `v` of a `kind` column to its builder.
///
/// # Errors
/// What went wrong, as text: a value the driver can't decode, or a
/// `numeric` that doesn't fit.
fn append(kind: Kind, b: &mut Builder, v: PgValueRef<'_>) -> Result<(), String> {
    match (kind, b) {
        (Kind::Int2, Builder::Int(b)) => b.append_option(get::<i16>(v)?.map(i64::from)),
        (Kind::Int4, Builder::Int(b)) => b.append_option(get::<i32>(v)?.map(i64::from)),
        (Kind::Int8, Builder::Int(b)) => b.append_option(get::<i64>(v)?),
        (Kind::Float4, Builder::Float(b)) => b.append_option(get::<f32>(v)?.map(f64::from)),
        (Kind::Float8, Builder::Float(b)) => b.append_option(get::<f64>(v)?),
        (Kind::Bool, Builder::Bool(b)) => b.append_option(get::<bool>(v)?),
        (Kind::Text, Builder::Text(b)) => b.append_option(get::<&str>(v)?),
        (Kind::Uuid, Builder::Text(b)) => match get::<Uuid>(v)? {
            Some(u) => b.append_value(u.hyphenated().encode_lower(&mut Uuid::encode_buffer())),
            None => b.append_null(),
        },
        (Kind::Json, Builder::Text(b)) => {
            b.append_option(get::<&JsonRawValue>(v)?.map(JsonRawValue::get));
        }
        (Kind::Numeric, Builder::Decimal(b)) => match get::<BigDecimal>(v)? {
            Some(d) => b.append_value(decimal(&d)?),
            None => b.append_null(),
        },
        (Kind::Date, Builder::Date(b)) => b.append_option(get::<NaiveDate>(v)?.map(days)),
        (Kind::Timestamp, Builder::Timestamp(b)) => {
            b.append_option(get::<NaiveDateTime>(v)?.map(|t| t.and_utc().timestamp_micros()));
        }
        (Kind::TimestampTz, Builder::Timestamp(b)) => {
            b.append_option(get::<DateTime<Utc>>(v)?.map(|t| t.timestamp_micros()));
        }
        (Kind::Bytes, Builder::Bytes(b)) => b.append_option(get::<&[u8]>(v)?),
        _ => unreachable!("builders are made per kind"),
    }
    Ok(())
}

/// Days since 1970-01-01 of `d`, as Arrow stores dates.
fn days(d: NaiveDate) -> i32 {
    d.num_days_from_ce() - EPOCH_DAYS_FROM_CE
}

/// `d` as a big_number: an integer of [`DEFAULT_SCALE`] digits after the
/// point and at most [`DECIMAL_PRECISION`] digits in all.
///
/// # Errors
/// More digits after the point than the scale (the value would be
/// rounded), or too many digits in all.
pub(super) fn decimal(d: &BigDecimal) -> Result<i128, String> {
    let scaled = d.with_scale(i64::from(DEFAULT_SCALE));
    if scaled != *d {
        return Err(format!(
            "{d} has more than {DEFAULT_SCALE} digits after the point; round it in the query"
        ));
    }
    let (digits, _) = scaled.into_bigint_and_exponent();
    i128::try_from(digits)
        .ok()
        .filter(|v| Decimal128Type::is_valid_decimal_precision(*v, DECIMAL_PRECISION))
        .ok_or_else(|| format!("{d} has more than {DECIMAL_PRECISION} digits"))
}
