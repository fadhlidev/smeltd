//! Shared parameterized SQL helpers for Data Warehouse dimension nodes
//! (`combination_lookup_update` and `dimension_lookup_update`) across
//! PostgreSQL, MySQL/MariaDB, and SQLite.

use arrow_array::cast::AsArray;
use arrow_array::types::{Float64Type, Int64Type};
use arrow_array::{Array, ArrayRef};
use arrow_cast::display::{ArrayFormatter, FormatOptions};
use arrow_schema::DataType;
use smeltd_core::Diagnostic;
use sqlx::mysql::{MySqlArguments, MySqlConnection};
use sqlx::postgres::{PgArguments, PgConnection};
use sqlx::sqlite::{SqliteArguments, SqliteConnection};
use sqlx::{Arguments as _, AssertSqlSafe, Row as _};

use crate::dialect::Dialect;

/// A scalar parameter value extracted from an Arrow column cell.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum DbVal {
    /// SQL `NULL`.
    Null,
    /// 64-bit signed integer.
    Int(i64),
    /// 64-bit floating-point number.
    Float(f64),
    /// Boolean value.
    Bool(bool),
    /// Text (including formatted dates, timestamps, decimals, and strings).
    Text(String),
}

impl DbVal {
    /// Extracts the value at `row` of `col` into a bindable [`DbVal`].
    pub(crate) fn from_array(col: &ArrayRef, row: usize) -> Result<Self, Diagnostic> {
        if col.is_null(row) {
            return Ok(Self::Null);
        }
        Ok(match col.data_type() {
            DataType::Int64 => Self::Int(col.as_primitive::<Int64Type>().value(row)),
            DataType::Float64 => Self::Float(col.as_primitive::<Float64Type>().value(row)),
            DataType::Boolean => Self::Bool(col.as_boolean().value(row)),
            DataType::Utf8 => Self::Text(col.as_string::<i32>().value(row).to_owned()),
            DataType::LargeUtf8 => Self::Text(col.as_string::<i64>().value(row).to_owned()),
            DataType::Utf8View => Self::Text(col.as_string_view().value(row).to_owned()),
            _ => {
                let text = ArrayFormatter::try_new(col.as_ref(), &FormatOptions::default())
                    .map_err(|e| {
                        Diagnostic::error("Could not format a column value for SQL.")
                            .with_detail(e.to_string())
                    })?
                    .value(row)
                    .to_string();
                Self::Text(text)
            }
        })
    }

    /// Text representation used for comparing dimension attributes (`None` for `Null`).
    pub(crate) fn as_comparable_text(&self) -> Option<String> {
        match self {
            Self::Null => None,
            Self::Int(v) => Some(v.to_string()),
            Self::Float(v) => Some(v.to_string()),
            Self::Bool(v) => Some(if *v { "1".to_owned() } else { "0".to_owned() }),
            Self::Text(s) => Some(s.clone()),
        }
    }
}

/// Active database connection across PostgreSQL, MySQL/MariaDB, and SQLite.
pub(crate) enum DbConn<'c> {
    /// PostgreSQL connection.
    Pg(&'c mut PgConnection),
    /// MySQL / MariaDB connection.
    Mysql(&'c mut MySqlConnection),
    /// SQLite connection.
    Sqlite(&'c mut SqliteConnection),
}

impl DbConn<'_> {
    /// SQL dialect of the active connection.
    pub(crate) fn dialect(&self) -> Dialect {
        match self {
            Self::Pg(_) => Dialect::Postgres,
            Self::Mysql(_) => Dialect::Mysql,
            Self::Sqlite(_) => Dialect::Sqlite,
        }
    }

    /// Quotes an identifier (`table`, `schema`, or `column`) for the active dialect.
    pub(crate) fn quote(&self, ident: &str) -> String {
        self.dialect().quote(ident)
    }

    /// Quotes an optional `schema.table` reference for the active dialect.
    pub(crate) fn quote_table(&self, schema: Option<&str>, table: &str) -> String {
        match schema {
            Some(s) => format!("{}.{}", self.quote(s), self.quote(table)),
            None => self.quote(table),
        }
    }

    /// Returns the positional parameter placeholder (`$n` on Postgres, `?` elsewhere).
    pub(crate) fn placeholder(&self, one_based: usize) -> String {
        match self {
            Self::Pg(_) => format!("${one_based}"),
            Self::Mysql(_) | Self::Sqlite(_) => "?".to_owned(),
        }
    }

    /// Executes a raw SQL control statement (`BEGIN`, `COMMIT`, `ROLLBACK`)
    /// using the text protocol (required by MySQL 8.4+, which rejects transaction
    /// control statements in the prepared statement protocol).
    async fn execute_raw(&mut self, sql: &str) -> Result<(), sqlx::Error> {
        match self {
            Self::Pg(c) => {
                sqlx::raw_sql(AssertSqlSafe(sql)).execute(&mut **c).await?;
            }
            Self::Mysql(c) => {
                sqlx::raw_sql(AssertSqlSafe(sql)).execute(&mut **c).await?;
            }
            Self::Sqlite(c) => {
                sqlx::raw_sql(AssertSqlSafe(sql)).execute(&mut **c).await?;
            }
        }
        Ok(())
    }

    /// Starts a transaction when `enabled`.
    pub(crate) async fn begin(&mut self, enabled: bool) -> Result<(), Diagnostic> {
        if !enabled {
            return Ok(());
        }
        self.execute_raw("BEGIN").await.map_err(|e| {
            Diagnostic::error("Could not start transaction.").with_detail(e.to_string())
        })
    }

    /// Commits a transaction when `enabled`.
    pub(crate) async fn commit(&mut self, enabled: bool) -> Result<(), Diagnostic> {
        if !enabled {
            return Ok(());
        }
        self.execute_raw("COMMIT").await.map_err(|e| {
            Diagnostic::error("Could not commit transaction.").with_detail(e.to_string())
        })
    }

    /// Rolls back a transaction when `enabled`, ignoring secondary errors.
    pub(crate) async fn rollback(&mut self, enabled: bool) {
        if enabled {
            let _ = self.execute_raw("ROLLBACK").await;
        }
    }

    /// Executes a parameterized SQL statement with no result rows.
    pub(crate) async fn execute(&mut self, sql: &str, params: &[DbVal]) -> Result<(), sqlx::Error> {
        match self {
            Self::Pg(c) => {
                let args = pg_args(params)?;
                sqlx::query_with(AssertSqlSafe(sql), args)
                    .execute(&mut **c)
                    .await?;
            }
            Self::Mysql(c) => {
                let args = mysql_args(params)?;
                sqlx::query_with(AssertSqlSafe(sql), args)
                    .execute(&mut **c)
                    .await?;
            }
            Self::Sqlite(c) => {
                let args = sqlite_args(params)?;
                sqlx::query_with(AssertSqlSafe(sql), args)
                    .execute(&mut **c)
                    .await?;
            }
        }
        Ok(())
    }

    /// Fetches an optional single `i64` column from the first matching row.
    pub(crate) async fn fetch_opt_i64(
        &mut self,
        sql: &str,
        params: &[DbVal],
    ) -> Result<Option<i64>, sqlx::Error> {
        match self {
            Self::Pg(c) => {
                let args = pg_args(params)?;
                let row = sqlx::query_with(AssertSqlSafe(sql), args)
                    .fetch_optional(&mut **c)
                    .await?;
                Ok(row.map(|r| r.try_get::<i64, _>(0)).transpose()?)
            }
            Self::Mysql(c) => {
                let args = mysql_args(params)?;
                let row = sqlx::query_with(AssertSqlSafe(sql), args)
                    .fetch_optional(&mut **c)
                    .await?;
                Ok(row.map(|r| r.try_get::<i64, _>(0)).transpose()?)
            }
            Self::Sqlite(c) => {
                let args = sqlite_args(params)?;
                let row = sqlx::query_with(AssertSqlSafe(sql), args)
                    .fetch_optional(&mut **c)
                    .await?;
                Ok(row.map(|r| r.try_get::<i64, _>(0)).transpose()?)
            }
        }
    }

    /// Fetches `(technical_key, version, attr_texts)` for SCD dimension lookup,
    /// where `attr_count` text-cast attribute columns follow columns 0 and 1.
    pub(crate) async fn fetch_opt_dim_row(
        &mut self,
        sql: &str,
        params: &[DbVal],
        attr_count: usize,
    ) -> Result<Option<(i64, i64, Vec<Option<String>>)>, sqlx::Error> {
        match self {
            Self::Pg(c) => {
                let args = pg_args(params)?;
                let Some(row) = sqlx::query_with(AssertSqlSafe(sql), args)
                    .fetch_optional(&mut **c)
                    .await?
                else {
                    return Ok(None);
                };
                let tk: i64 = row.try_get(0)?;
                let ver: i64 = row.try_get(1)?;
                let mut attrs = Vec::with_capacity(attr_count);
                for i in 0..attr_count {
                    attrs.push(row.try_get::<Option<String>, _>(2 + i)?);
                }
                Ok(Some((tk, ver, attrs)))
            }
            Self::Mysql(c) => {
                let args = mysql_args(params)?;
                let Some(row) = sqlx::query_with(AssertSqlSafe(sql), args)
                    .fetch_optional(&mut **c)
                    .await?
                else {
                    return Ok(None);
                };
                let tk: i64 = row.try_get(0)?;
                let ver: i64 = row.try_get(1)?;
                let mut attrs = Vec::with_capacity(attr_count);
                for i in 0..attr_count {
                    attrs.push(row.try_get::<Option<String>, _>(2 + i)?);
                }
                Ok(Some((tk, ver, attrs)))
            }
            Self::Sqlite(c) => {
                let args = sqlite_args(params)?;
                let Some(row) = sqlx::query_with(AssertSqlSafe(sql), args)
                    .fetch_optional(&mut **c)
                    .await?
                else {
                    return Ok(None);
                };
                let tk: i64 = row.try_get(0)?;
                let ver: i64 = row.try_get(1)?;
                let mut attrs = Vec::with_capacity(attr_count);
                for i in 0..attr_count {
                    attrs.push(row.try_get::<Option<String>, _>(2 + i)?);
                }
                Ok(Some((tk, ver, attrs)))
            }
        }
    }
}

/// Binds `params` into [`PgArguments`].
fn pg_args(params: &[DbVal]) -> Result<PgArguments, sqlx::Error> {
    let mut args = PgArguments::default();
    for p in params {
        let res = match p {
            DbVal::Null => args.add(None::<String>),
            DbVal::Int(v) => args.add(*v),
            DbVal::Float(v) => args.add(*v),
            DbVal::Bool(v) => args.add(*v),
            DbVal::Text(s) => args.add(s.as_str()),
        };
        res.map_err(sqlx::Error::Encode)?;
    }
    Ok(args)
}

/// Binds `params` into [`MySqlArguments`].
fn mysql_args(params: &[DbVal]) -> Result<MySqlArguments, sqlx::Error> {
    let mut args = MySqlArguments::default();
    for p in params {
        let res = match p {
            DbVal::Null => args.add(None::<String>),
            DbVal::Int(v) => args.add(*v),
            DbVal::Float(v) => args.add(*v),
            DbVal::Bool(v) => args.add(*v),
            DbVal::Text(s) => args.add(s.as_str()),
        };
        res.map_err(sqlx::Error::Encode)?;
    }
    Ok(args)
}

/// Binds `params` into [`SqliteArguments`].
fn sqlite_args(params: &[DbVal]) -> Result<SqliteArguments, sqlx::Error> {
    let mut args = SqliteArguments::default();
    for p in params {
        let res = match p {
            DbVal::Null => args.add(None::<String>),
            DbVal::Int(v) => args.add(*v),
            DbVal::Float(v) => args.add(*v),
            DbVal::Bool(v) => args.add(*v),
            DbVal::Text(s) => args.add(s.as_str()),
        };
        res.map_err(sqlx::Error::Encode)?;
    }
    Ok(args)
}
