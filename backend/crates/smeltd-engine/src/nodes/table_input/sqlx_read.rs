//! Reading a query result from MySQL, MariaDB or SQLite through sqlx.
//!
//! MySQL describes its columns when the query is prepared, so their types
//! are known before any row. SQLite keeps a type per value: a column takes
//! its declared type, or else the type of its value in the first record.

use std::fmt::Write as _;

use chrono::{NaiveDate, NaiveDateTime};
use futures_util::TryStreamExt as _;
use smeltd_core::{Diagnostic, ValueType};
use sqlx::mysql::types::MySqlTime;
use sqlx::mysql::{MySql, MySqlConnection, MySqlValueRef};
use sqlx::sqlite::{Sqlite, SqliteConnection, SqliteRow, SqliteValueRef};
use sqlx::types::BigDecimal;
use sqlx::{
    AssertSqlSafe, Column as _, Decode, Executor as _, Row as _, SqlSafeStr as _, Statement as _,
    TypeInfo as _, ValueRef as _,
};

use super::batch::{Batch, Cell, Sink, days, unreadable};
use super::read::{query_failed, sql_key};
use crate::dialect::Dialect;
use crate::nodes::postgres::columns::decimal;

/// How a MySQL column is decoded.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum My {
    /// Signed integers, and unsigned ones up to `INT UNSIGNED`.
    Int,
    /// `BIGINT UNSIGNED`: fails above the largest integer.
    UInt,
    /// `FLOAT`, `DOUBLE`.
    Float,
    /// `BOOLEAN` (`TINYINT(1)`).
    Bool,
    /// Text, `ENUM`, `SET` and `JSON`.
    Text,
    /// `DECIMAL`.
    Decimal,
    /// `DATE`.
    Date,
    /// `DATETIME`, `TIMESTAMP`.
    DateTime,
    /// `TIME`, a duration that can pass 24 hours: read as text.
    Time,
    /// Binary strings and blobs.
    Bytes,
}

/// The decoding and smeltd type of a MySQL column of type `type_name`, as
/// sqlx names it; `None` when it has no smeltd type.
pub(crate) fn my_kind(type_name: &str) -> Option<(My, ValueType)> {
    let ty = Dialect::Mysql.value_type(type_name)?;
    let kind = match (ty, type_name) {
        (_, "BIGINT UNSIGNED") => My::UInt,
        (_, "TIME") => My::Time,
        (ValueType::Integer, _) => My::Int,
        (ValueType::Number, _) => My::Float,
        (ValueType::Boolean, _) => My::Bool,
        (ValueType::String | ValueType::Json, _) => My::Text,
        (ValueType::BigNumber, _) => My::Decimal,
        (ValueType::Date, _) => My::Date,
        (ValueType::Timestamp, _) => My::DateTime,
        (ValueType::Binary, _) => My::Bytes,
    };
    Some((kind, ty))
}

/// Decodes `v` as a `T`; the caller has checked it isn't null.
fn dec<'r, DB: sqlx::Database, T: Decode<'r, DB>>(v: DB::ValueRef<'r>) -> Result<T, String> {
    T::decode(v).map_err(|e| e.to_string())
}

/// The cell of MySQL value `v` in a `kind` column; `buf` holds text made
/// for it.
///
/// # Errors
/// The driver can't decode the value, or it doesn't fit its smeltd type.
pub(crate) fn my_cell<'r>(
    kind: My,
    v: MySqlValueRef<'r>,
    buf: &'r mut String,
) -> Result<Cell<'r>, String> {
    if v.is_null() {
        return Ok(Cell::Null);
    }
    Ok(match kind {
        My::Int => Cell::Int(dec::<MySql, i64>(v)?),
        My::UInt => {
            let u = dec::<MySql, u64>(v)?;
            Cell::Int(i64::try_from(u).map_err(|_| format!("{u} is larger than an integer holds"))?)
        }
        My::Float => Cell::Float(dec::<MySql, f64>(v)?),
        My::Bool => Cell::Bool(dec::<MySql, bool>(v)?),
        My::Text => Cell::Text(dec::<MySql, &str>(v)?),
        My::Decimal => Cell::Decimal(decimal(&dec::<MySql, BigDecimal>(v)?)?),
        My::Date => Cell::Date(days(dec::<MySql, NaiveDate>(v)?)),
        My::DateTime => {
            Cell::Timestamp(dec::<MySql, NaiveDateTime>(v)?.and_utc().timestamp_micros())
        }
        My::Time => {
            buf.clear();
            let _ = write!(buf, "{}", dec::<MySql, MySqlTime>(v)?);
            Cell::Text(buf)
        }
        My::Bytes => Cell::Bytes(dec::<MySql, &[u8]>(v)?),
    })
}

/// Runs `sql` on a MySQL or MariaDB connection and sends its rows. Stops
/// early, without an error, once nothing downstream listens.
///
/// # Errors
/// The query fails, returns a column the node can't read, or a value that
/// can't be read.
pub(crate) async fn mysql(
    conn: &mut MySqlConnection,
    sql: &str,
    io: &mut impl Sink,
) -> Result<(), Diagnostic> {
    // Prepared first, so the columns are known even when no row comes.
    let sql = AssertSqlSafe(sql.to_owned()).into_sql_str();
    let statement = (&mut *conn).prepare(sql).await.map_err(query_failed)?;
    let mut kinds = Vec::with_capacity(statement.columns().len());
    let mut columns = Vec::with_capacity(kinds.capacity());
    for c in statement.columns() {
        let type_name = c.type_info().name();
        let (kind, ty) =
            my_kind(type_name).ok_or_else(|| unreadable(c.name(), type_name, &sql_key()))?;
        kinds.push(kind);
        columns.push((c.name().to_owned(), ty));
    }
    let mut batch = Batch::new(columns, &sql_key())?;
    let mut rows = statement.query().fetch(&mut *conn);
    let (mut n, mut buf) = (0_u64, String::new());
    while let Some(row) = rows.try_next().await.map_err(query_failed)? {
        n += 1;
        for (i, kind) in kinds.iter().enumerate() {
            let v = row
                .try_get_raw(i)
                .map_err(|e| batch.bad(i, n, e.to_string()))?;
            let cell = my_cell(*kind, v, &mut buf).map_err(|e| batch.bad(i, n, e))?;
            batch.push(i, n, cell)?;
        }
        batch.end_row();
        if !batch.send_full(io).await? {
            return Ok(());
        }
    }
    batch.send_rest(io).await
}

/// How a SQLite column is read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Lite {
    /// Integer values.
    Int,
    /// Real values; integers too.
    Float,
    /// Integers 0 and not 0, for a declared `BOOLEAN`.
    Bool,
    /// Text values; numbers are written as text.
    Text,
    /// Text `YYYY-MM-DD`, for a declared `DATE`.
    Date,
    /// Text, Unix seconds or Julian days, for a declared `DATETIME`.
    DateTime,
    /// Blobs; text as its bytes.
    Bytes,
}

impl Lite {
    /// The smeltd type of the column.
    fn value_type(self) -> ValueType {
        match self {
            Self::Int => ValueType::Integer,
            Self::Float => ValueType::Number,
            Self::Bool => ValueType::Boolean,
            Self::Text => ValueType::String,
            Self::Date => ValueType::Date,
            Self::DateTime => ValueType::Timestamp,
            Self::Bytes => ValueType::Binary,
        }
    }

    /// The kind for a column whose declared type sqlx names `declared`,
    /// `None` when that says nothing (no declared type, or `NUMERIC`).
    fn declared(declared: &str) -> Option<Self> {
        Some(match declared {
            "INTEGER" => Self::Int,
            "REAL" => Self::Float,
            "BOOLEAN" => Self::Bool,
            "TEXT" | "TIME" => Self::Text,
            "DATE" => Self::Date,
            "DATETIME" => Self::DateTime,
            "BLOB" => Self::Bytes,
            _ => return None,
        })
    }

    /// The kind for a column without a declared type, from the storage
    /// class of its first value: text when that is null.
    fn of_value(class: Class) -> Self {
        match class {
            Class::Integer => Self::Int,
            Class::Real => Self::Float,
            Class::Blob => Self::Bytes,
            Class::Text | Class::Null => Self::Text,
        }
    }
}

/// The storage class of one SQLite value.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Class {
    /// Null.
    Null,
    /// A 64-bit integer.
    Integer,
    /// A floating point number.
    Real,
    /// Text.
    Text,
    /// Bytes.
    Blob,
}

/// The storage class of `v`.
fn class(v: &SqliteValueRef<'_>) -> Class {
    if v.is_null() {
        return Class::Null;
    }
    match v.type_info().name() {
        "INTEGER" => Class::Integer,
        "REAL" => Class::Real,
        "BLOB" => Class::Blob,
        _ => Class::Text,
    }
}

/// The kinds and the batch of the columns of a prepared SQLite statement,
/// using each column's declared type (defaulting to text when undeclared).
///
/// # Errors
/// Two columns with one name.
pub(crate) fn lite_prepared(
    cols: &[sqlx::sqlite::SqliteColumn],
    at: &smeltd_core::KeyPath,
) -> Result<(Vec<Lite>, Batch), Diagnostic> {
    let mut kinds = Vec::with_capacity(cols.len());
    let mut columns = Vec::with_capacity(cols.len());
    for c in cols {
        let kind = Lite::declared(c.type_info().name()).unwrap_or(Lite::Text);
        kinds.push(kind);
        columns.push((c.name().to_owned(), kind.value_type()));
    }
    Ok((kinds, Batch::new(columns, at)?))
}

/// The kinds and the batch of the columns of `row`, the first record.
///
/// # Errors
/// Two columns with one name.
pub(crate) fn lite_columns(row: &SqliteRow) -> Result<(Vec<Lite>, Batch), Diagnostic> {
    let mut kinds = Vec::with_capacity(row.columns().len());
    let mut columns = Vec::with_capacity(kinds.capacity());
    for (i, c) in row.columns().iter().enumerate() {
        let kind = Lite::declared(c.type_info().name()).unwrap_or_else(|| {
            let first = row.try_get_raw(i).map_or(Class::Null, |v| class(&v));
            Lite::of_value(first)
        });
        kinds.push(kind);
        columns.push((c.name().to_owned(), kind.value_type()));
    }
    Ok((kinds, Batch::new(columns, &sql_key())?))
}

/// The cell of SQLite value `v` in a `kind` column; `buf` holds text made
/// for it.
///
/// # Errors
/// The value is of a storage class the column doesn't take, or can't be
/// decoded (a date that isn't one).
pub(crate) fn lite_cell<'r>(
    kind: Lite,
    v: SqliteValueRef<'r>,
    buf: &'r mut String,
) -> Result<Cell<'r>, String> {
    let found = class(&v);
    Ok(match (kind, found) {
        (_, Class::Null) => Cell::Null,
        (Lite::Int, Class::Integer) => Cell::Int(dec::<Sqlite, i64>(v)?),
        (Lite::Bool, Class::Integer) => Cell::Bool(dec::<Sqlite, bool>(v)?),
        (Lite::Float, Class::Real | Class::Integer) => Cell::Float(dec::<Sqlite, f64>(v)?),
        (Lite::Text, Class::Text) => Cell::Text(dec::<Sqlite, &str>(v)?),
        (Lite::Text, Class::Integer) => {
            buf.clear();
            let _ = write!(buf, "{}", dec::<Sqlite, i64>(v)?);
            Cell::Text(buf)
        }
        (Lite::Text, Class::Real) => {
            buf.clear();
            let _ = write!(buf, "{}", dec::<Sqlite, f64>(v)?);
            Cell::Text(buf)
        }
        (Lite::Bytes, Class::Blob | Class::Text) => Cell::Bytes(dec::<Sqlite, &[u8]>(v)?),
        (Lite::Date, Class::Text) => Cell::Date(days(dec::<Sqlite, NaiveDate>(v)?)),
        (Lite::DateTime, Class::Text | Class::Integer | Class::Real) => Cell::Timestamp(
            dec::<Sqlite, NaiveDateTime>(v)?
                .and_utc()
                .timestamp_micros(),
        ),
        (kind, found) => {
            return Err(format!(
                "a {} value can't be read as {}",
                format!("{found:?}").to_lowercase(),
                crate::types::type_name(kind.value_type())
            ));
        }
    })
}

/// Runs `sql` on a SQLite connection and sends its rows. Stops early,
/// without an error, once nothing downstream listens.
///
/// # Errors
/// The query fails, or a value doesn't fit its column.
pub(crate) async fn sqlite(
    conn: &mut SqliteConnection,
    sql: &str,
    io: &mut impl Sink,
) -> Result<(), Diagnostic> {
    let mut rows = sqlx::query::<Sqlite>(AssertSqlSafe(sql.to_owned())).fetch(&mut *conn);
    let mut state: Option<(Vec<Lite>, Batch)> = None;
    let (mut n, mut buf) = (0_u64, String::new());
    while let Some(row) = rows.try_next().await.map_err(query_failed)? {
        n += 1;
        if state.is_none() {
            state = Some(lite_columns(&row)?);
        }
        let Some((kinds, batch)) = state.as_mut() else {
            continue;
        };
        for (i, kind) in kinds.iter().enumerate() {
            let v = row
                .try_get_raw(i)
                .map_err(|e| batch.bad(i, n, e.to_string()))?;
            let cell = lite_cell(*kind, v, &mut buf).map_err(|e| batch.bad(i, n, e))?;
            batch.push(i, n, cell)?;
        }
        batch.end_row();
        if !batch.send_full(io).await? {
            return Ok(());
        }
    }
    match state.as_mut() {
        Some((_, batch)) => batch.send_rest(io).await,
        None => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// MySQL type names map to a decoding and a smeltd type.
    #[test]
    fn maps_mysql_types() {
        for (name, kind, ty) in [
            ("BIGINT", My::Int, ValueType::Integer),
            ("INT UNSIGNED", My::Int, ValueType::Integer),
            ("BIGINT UNSIGNED", My::UInt, ValueType::Integer),
            ("YEAR", My::Int, ValueType::Integer),
            ("DOUBLE", My::Float, ValueType::Number),
            ("BOOLEAN", My::Bool, ValueType::Boolean),
            ("VARCHAR", My::Text, ValueType::String),
            ("ENUM", My::Text, ValueType::String),
            ("JSON", My::Text, ValueType::Json),
            ("DECIMAL", My::Decimal, ValueType::BigNumber),
            ("DATE", My::Date, ValueType::Date),
            ("TIMESTAMP", My::DateTime, ValueType::Timestamp),
            ("DATETIME", My::DateTime, ValueType::Timestamp),
            ("TIME", My::Time, ValueType::String),
            ("VARBINARY", My::Bytes, ValueType::Binary),
            ("LONGBLOB", My::Bytes, ValueType::Binary),
        ] {
            assert_eq!(my_kind(name), Some((kind, ty)), "{name}");
        }
        for name in ["GEOMETRY", "BIT", "NULL"] {
            assert_eq!(my_kind(name), None, "{name}");
        }
    }

    /// SQLite declared types decide the kind; others defer to the value.
    #[test]
    fn maps_sqlite_types() {
        assert_eq!(Lite::declared("INTEGER"), Some(Lite::Int));
        assert_eq!(Lite::declared("TIME"), Some(Lite::Text));
        assert_eq!(Lite::declared("NULL"), None);
        assert_eq!(Lite::declared("NUMERIC"), None);
        assert_eq!(Lite::of_value(Class::Real), Lite::Float);
        assert_eq!(Lite::of_value(Class::Null), Lite::Text);
        assert_eq!(Lite::of_value(Class::Blob).value_type(), ValueType::Binary);
        assert_eq!(Lite::Bool.value_type(), ValueType::Boolean);
        assert_eq!(Lite::Date.value_type(), ValueType::Date);
        assert_eq!(Lite::DateTime.value_type(), ValueType::Timestamp);
    }
}
