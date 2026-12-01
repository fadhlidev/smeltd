//! Binding converted batches as statement parameters: insert statements
//! of many rows, and each value bound by its Arrow type.
//!
//! Batches reach here already converted to the column types by the
//! writing plan, so every column is one of smeltd's own Arrow types.

use std::fmt::Write as _;
use std::sync::Arc;

use arrow_array::cast::AsArray as _;
use arrow_array::temporal_conversions::{date32_to_datetime, timestamp_us_to_datetime};
use arrow_array::types::{
    Date32Type, Decimal128Type, DecimalType as _, Float64Type, Int64Type, TimestampMicrosecondType,
};
use arrow_array::{
    Array as _, BinaryArray, BooleanArray, Date32Array, Decimal128Array, Float64Array, Int64Array,
    RecordBatch, StringArray, TimestampMicrosecondArray,
};
use arrow_schema::{DataType, TimeUnit};
use chrono::{NaiveDate, NaiveDateTime};
use smeltd_core::Diagnostic;

use super::bulk::BulkCache;
use crate::dialect::Dialect;
use crate::types::DECIMAL_PRECISION;

/// Most rows one insert statement carries: SQL Server refuses more in one
/// `VALUES` list, and larger statements gain nothing elsewhere.
pub(crate) const ROWS_PER_STATEMENT: usize = 1000;

/// Most parameters one statement of `dialect` may carry: 2100 for SQL
/// Server (one is kept back), 32766 for SQLite, 10000 for BigQuery, 65535
/// for the others.
pub(crate) const fn max_params(dialect: Dialect) -> usize {
    match dialect {
        Dialect::Sqlserver => 2099,
        Dialect::Sqlite => 32766,
        Dialect::Bigquery => 10_000,
        Dialect::Mysql | Dialect::Postgres | Dialect::Clickhouse | Dialect::Snowflake => 65535,
    }
}

/// Most rows one BigQuery insert carries: its rows are a `UNION ALL` of
/// selects, and the local test server hangs on much more than 200 of them.
const BIGQUERY_ROWS: usize = 200;

/// Rows of `width` columns that fit one statement of `dialect`.
pub(crate) fn rows_per_statement(dialect: Dialect, width: usize) -> usize {
    let most = match dialect {
        Dialect::Bigquery => BIGQUERY_ROWS,
        _ => ROWS_PER_STATEMENT,
    };
    (max_params(dialect) / width.max(1)).clamp(1, most)
}

/// `INSERT INTO table (columns) VALUES (...), ...` for `rows` rows, with
/// the parameters of `dialect`, counted row by row.
pub(crate) fn insert_sql(dialect: Dialect, table: &str, columns: &[String], rows: usize) -> String {
    let mut sql = format!("INSERT INTO {table} (");
    for (i, c) in columns.iter().enumerate() {
        if i > 0 {
            sql.push_str(", ");
        }
        sql.push_str(&dialect.quote(c));
    }
    sql.push_str(") VALUES ");
    let mut n = 0;
    for r in 0..rows {
        sql.push_str(if r == 0 { "(" } else { ", (" });
        for i in 0..columns.len() {
            n += 1;
            if i > 0 {
                sql.push_str(", ");
            }
            match dialect {
                Dialect::Sqlserver => {
                    let _ = write!(sql, "@P{n}");
                }
                Dialect::Postgres => {
                    let _ = write!(sql, "${n}");
                }
                Dialect::Clickhouse => {
                    let _ = write!(sql, "{{p{n}:String}}");
                }
                Dialect::Mysql | Dialect::Sqlite | Dialect::Snowflake | Dialect::Bigquery => {
                    sql.push('?');
                }
            }
        }
        sql.push(')');
    }
    sql
}

/// One column of a converted batch, typed.
pub(crate) enum Col<'a> {
    /// `integer`.
    Int(&'a Int64Array),
    /// `number`.
    Float(&'a Float64Array),
    /// `big_number`, with its scale.
    Decimal(&'a Decimal128Array, i8),
    /// `boolean`.
    Bool(&'a BooleanArray),
    /// `string` and `json`.
    Text(&'a StringArray),
    /// `date`.
    Date(&'a Date32Array),
    /// `timestamp` (UTC microseconds).
    Timestamp(&'a TimestampMicrosecondArray),
    /// `binary`.
    Bytes(&'a BinaryArray),
}

/// The typed columns of a converted batch.
pub(crate) struct Cols<'a>(pub Vec<Col<'a>>);

impl<'a> Cols<'a> {
    /// Types the columns of `batch`.
    ///
    /// # Errors
    /// Only on a bug: the plan converts every column to a smeltd type.
    pub(crate) fn new(batch: &'a RecordBatch) -> Result<Self, Diagnostic> {
        batch
            .columns()
            .iter()
            .map(|a| {
                Ok(match a.data_type() {
                    DataType::Int64 => Col::Int(a.as_primitive::<Int64Type>()),
                    DataType::Float64 => Col::Float(a.as_primitive::<Float64Type>()),
                    DataType::Decimal128(_, s) => {
                        Col::Decimal(a.as_primitive::<Decimal128Type>(), *s)
                    }
                    DataType::Boolean => Col::Bool(a.as_boolean()),
                    DataType::Utf8 => Col::Text(a.as_string::<i32>()),
                    DataType::Date32 => Col::Date(a.as_primitive::<Date32Type>()),
                    DataType::Timestamp(TimeUnit::Microsecond, _) => {
                        Col::Timestamp(a.as_primitive::<TimestampMicrosecondType>())
                    }
                    DataType::Binary => Col::Bytes(a.as_binary::<i32>()),
                    other => {
                        return Err(Diagnostic::error(format!(
                            "Values of Arrow type {other} can't be bound."
                        )));
                    }
                })
            })
            .collect::<Result<_, _>>()
            .map(Self)
    }
}

impl Col<'_> {
    /// The value at `row` as an integer, `None` when null.
    fn int(a: &Int64Array, row: usize) -> Option<i64> {
        a.is_valid(row).then(|| a.value(row))
    }

    /// The decimal at `row` as text (`-12.50`), `None` when null or too
    /// big once its negative scale is applied.
    pub(crate) fn decimal_text(a: &Decimal128Array, scale: i8, row: usize) -> Option<String> {
        let (v, s) = normal(a.is_valid(row).then(|| a.value(row))?, scale)?;
        Some(Decimal128Type::format_decimal(
            v,
            DECIMAL_PRECISION,
            i8::try_from(s).ok()?,
        ))
    }

    /// The date at `row`, `None` when null or out of range.
    pub(crate) fn date(a: &Date32Array, row: usize) -> Option<NaiveDate> {
        a.is_valid(row)
            .then(|| date32_to_datetime(a.value(row)).map(|d| d.date()))
            .flatten()
    }

    /// The timestamp at `row` (UTC), `None` when null or out of range.
    pub(crate) fn timestamp(a: &TimestampMicrosecondArray, row: usize) -> Option<NaiveDateTime> {
        a.is_valid(row)
            .then(|| timestamp_us_to_datetime(a.value(row)))
            .flatten()
    }
}

impl Col<'_> {
    /// The value at `row` as the text a ClickHouse query parameter takes,
    /// `None` when null.
    ///
    /// # Errors
    /// Bytes that aren't UTF-8 text, or a decimal, date or timestamp out
    /// of range.
    pub(crate) fn text(&self, row: usize) -> Result<Option<String>, String> {
        let range = || "the value is out of range".to_owned();
        Ok(match self {
            Self::Int(a) => Self::int(a, row).map(|v| v.to_string()),
            Self::Float(a) => a.is_valid(row).then(|| a.value(row).to_string()),
            Self::Decimal(a, s) => match a.is_valid(row) {
                true => Some(Self::decimal_text(a, *s, row).ok_or_else(range)?),
                false => None,
            },
            Self::Bool(a) => a.is_valid(row).then(|| a.value(row).to_string()),
            Self::Text(a) => a.is_valid(row).then(|| a.value(row).to_owned()),
            Self::Date(a) => match a.is_valid(row) {
                true => Some(Self::date(a, row).ok_or_else(range)?.to_string()),
                false => None,
            },
            Self::Timestamp(a) => match a.is_valid(row) {
                true => Some(
                    Self::timestamp(a, row)
                        .ok_or_else(range)?
                        .format("%Y-%m-%d %H:%M:%S%.6f")
                        .to_string(),
                ),
                false => None,
            },
            Self::Bytes(a) => match a.is_valid(row) {
                true => Some(
                    std::str::from_utf8(a.value(row))
                        .map_err(|_| {
                            "binary values that aren't UTF-8 text can't be bound".to_owned()
                        })?
                        .to_owned(),
                ),
                false => None,
            },
        })
    }
}

impl Col<'_> {
    /// The value at `row` as the text a Snowflake binding (or a BigQuery
    /// parameter) takes, `None` when null: as [`Col::text`], but timestamps in ISO form with their
    /// offset (`2024-02-03T04:05:06.123456+00:00`) and bytes as hex.
    ///
    /// # Errors
    /// A decimal, date or timestamp out of range.
    pub(crate) fn snowflake_text(&self, row: usize) -> Result<Option<String>, String> {
        Ok(match self {
            Self::Timestamp(a) => match a.is_valid(row) {
                true => Some(
                    Self::timestamp(a, row)
                        .ok_or_else(|| "the value is out of range".to_owned())?
                        .format("%Y-%m-%dT%H:%M:%S%.6f+00:00")
                        .to_string(),
                ),
                false => None,
            },
            Self::Bytes(a) => a.is_valid(row).then(|| hex::encode_upper(a.value(row))),
            _ => self.text(row)?,
        })
    }
}

/// `value` at `scale` with a negative scale folded into the value: the
/// value and a scale of 0 to 38. `None` when the value overflows.
pub(crate) fn normal(value: i128, scale: i8) -> Option<(i128, u8)> {
    match u8::try_from(scale) {
        Ok(s) => Some((value, s)),
        Err(_) => {
            let up = 10_i128.checked_pow(u32::from(scale.unsigned_abs()))?;
            Some((value.checked_mul(up)?, 0))
        }
    }
}

/// Defines a function binding one value of a [`Col`] into sqlx arguments
/// of one driver (each driver has its own encoders).
macro_rules! sqlx_binder {
    ($name:ident, $args:ty) => {
        /// Adds the value of `col` at `row` to `args`.
        ///
        /// # Errors
        /// The driver can't encode the value.
        pub(crate) fn $name(
            args: &mut $args,
            col: &Col<'_>,
            row: usize,
        ) -> Result<(), sqlx::error::BoxDynError> {
            use sqlx::Arguments as _;
            match col {
                Col::Int(a) => args.add(Col::int(a, row)),
                Col::Float(a) => args.add(a.is_valid(row).then(|| a.value(row))),
                Col::Decimal(a, s) => args.add(Col::decimal_text(a, *s, row)),
                Col::Bool(a) => args.add(a.is_valid(row).then(|| a.value(row))),
                Col::Text(a) => args.add(a.is_valid(row).then(|| a.value(row))),
                Col::Date(a) => args.add(Col::date(a, row)),
                Col::Timestamp(a) => args.add(Col::timestamp(a, row)),
                Col::Bytes(a) => args.add(a.is_valid(row).then(|| a.value(row))),
            }
        }
    };
}

sqlx_binder!(add_mysql, sqlx::mysql::MySqlArguments);
sqlx_binder!(add_sqlite, sqlx::sqlite::SqliteArguments);

/// Binds the value of `col` at `row` to a SQL Server query.
pub(crate) fn bind_sqlserver<'a>(q: &mut tiberius::Query<'a>, col: &Col<'a>, row: usize) {
    match col {
        Col::Int(a) => q.bind(Col::int(a, row)),
        Col::Float(a) => q.bind(a.is_valid(row).then(|| a.value(row))),
        Col::Decimal(a, s) => q.bind(
            a.is_valid(row)
                .then(|| normal(a.value(row), *s))
                .flatten()
                .map(|(v, s)| tiberius::numeric::Numeric::new_with_scale(v, s)),
        ),
        Col::Bool(a) => q.bind(a.is_valid(row).then(|| a.value(row))),
        Col::Text(a) => q.bind(a.is_valid(row).then(|| a.value(row))),
        Col::Date(a) => q.bind(Col::date(a, row)),
        Col::Timestamp(a) => q.bind(Col::timestamp(a, row).map(|t| t.and_utc())),
        Col::Bytes(a) => q.bind(a.is_valid(row).then(|| a.value(row))),
    }
}

/// An insert statement made once and run many times.
struct Insert {
    /// Rows it carries.
    rows: usize,
    /// The statement.
    sql: Arc<str>,
}

/// The insert statements made so far, by rows carried: one for full
/// statements and one for the last of a batch, remade only when the
/// columns change.
#[derive(Default)]
pub(crate) struct InsertCache {
    /// Columns the statements write.
    columns: Vec<String>,
    /// Statements by rows carried (at most two kept).
    made: Vec<Insert>,
    /// The SQL Server table bulk loads go to, as described.
    pub bulk: BulkCache,
    /// The last ClickHouse insert: its target, columns and incoming
    /// types, its statement, and whether it needs `Time` types.
    pub clickhouse: Option<(ClickhouseKey, String, bool)>,
    /// The last Snowflake insert.
    pub snowflake: Option<super::snowflake::Insert>,
    /// The last BigQuery insert.
    pub bigquery: Option<super::bigquery::Insert>,
}

/// What a ClickHouse insert statement is made for: quoted target, column
/// names and incoming Arrow types.
pub(crate) type ClickhouseKey = (String, Vec<String>, Vec<DataType>);

impl InsertCache {
    /// The statement inserting `rows` rows into `columns` of `target`.
    pub(crate) fn get(
        &mut self,
        dialect: Dialect,
        target: &str,
        columns: &[String],
        rows: usize,
    ) -> Arc<str> {
        if self.columns != columns {
            self.columns = columns.to_vec();
            self.made.clear();
        }
        if let Some(i) = self.made.iter().find(|i| i.rows == rows) {
            return Arc::clone(&i.sql);
        }
        if self.made.len() >= 2 {
            self.made.pop();
        }
        let sql: Arc<str> = insert_sql(dialect, target, columns, rows).into();
        self.made.push(Insert {
            rows,
            sql: Arc::clone(&sql),
        });
        sql
    }
}
