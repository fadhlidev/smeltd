//! Looking at a database without running a pipeline: whether it answers
//! (`smeltd connection test`) and what tables and columns it holds
//! (`smeltd connection schema`).

use futures_util::TryStreamExt as _;
use smeltd_core::{Diagnostic, ValueType};
use sqlx::AssertSqlSafe;

use super::database::{Database, Pool};
use super::sqlserver::SqlServerClient;
use super::{bigquery, clickhouse, snowflake};
use crate::dialect::Dialect;

/// One column of a table, as the database describes it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColumnInfo {
    /// Schema (PostgreSQL, SQL Server) or database (MySQL) holding the
    /// table; empty for SQLite.
    pub schema: String,
    /// Table or view name.
    pub table: String,
    /// Column name.
    pub column: String,
    /// Column type as the database names it.
    pub type_name: String,
    /// The smeltd type the column is read as, if any.
    pub value_type: Option<ValueType>,
}

/// The query listing every column of the user's tables and views, in
/// table and column order, as text columns schema, table, column, type.
pub(super) fn columns_sql(dialect: Dialect) -> &'static str {
    match dialect {
        Dialect::Postgres => {
            "SELECT table_schema::text, table_name::text, column_name::text, udt_name::text \
             FROM information_schema.columns \
             WHERE table_schema NOT IN ('pg_catalog', 'information_schema') \
             ORDER BY table_schema, table_name, ordinal_position"
        }
        Dialect::Mysql => {
            "SELECT CAST(table_schema AS CHAR), CAST(table_name AS CHAR), \
                    CAST(column_name AS CHAR), CAST(column_type AS CHAR) \
             FROM information_schema.columns WHERE table_schema = DATABASE() \
             ORDER BY table_name, ordinal_position"
        }
        Dialect::Sqlite => {
            "SELECT '', m.name, p.name, p.type \
             FROM sqlite_master m JOIN pragma_table_info(m.name) p \
             WHERE m.type IN ('table', 'view') AND m.name NOT LIKE 'sqlite_%' \
             ORDER BY m.name, p.cid"
        }
        Dialect::Sqlserver => {
            "SELECT TABLE_SCHEMA, TABLE_NAME, COLUMN_NAME, DATA_TYPE \
             FROM INFORMATION_SCHEMA.COLUMNS \
             ORDER BY TABLE_SCHEMA, TABLE_NAME, ORDINAL_POSITION"
        }
        Dialect::Clickhouse => {
            "SELECT database, table, name, type FROM system.columns \
             WHERE database = currentDatabase() ORDER BY table, position"
        }
        Dialect::Snowflake => {
            "SELECT table_schema, table_name, column_name, data_type || \
                    iff(numeric_scale IS NULL, '', \
                        '(' || numeric_precision || ',' || numeric_scale || ')') \
             FROM information_schema.columns WHERE table_schema = current_schema() \
             ORDER BY table_name, ordinal_position"
        }
        // What BigQuery holds is read through its API (see
        // `Database::columns`), which every server answers; this is the
        // same question in SQL.
        Dialect::Bigquery => {
            "SELECT table_schema, table_name, column_name, data_type \
             FROM INFORMATION_SCHEMA.COLUMNS ORDER BY table_name, ordinal_position"
        }
    }
}

/// The query returning the server's version as one text value.
pub(super) fn version_sql(dialect: Dialect) -> &'static str {
    match dialect {
        Dialect::Postgres => "SELECT version()",
        Dialect::Mysql => "SELECT VERSION()",
        Dialect::Sqlite => "SELECT sqlite_version()",
        Dialect::Sqlserver => "SELECT CAST(@@VERSION AS NVARCHAR(4000))",
        Dialect::Clickhouse => "SELECT version()",
        Dialect::Snowflake => "SELECT current_version()",
        // BigQuery has no version to ask; see `Database::version`.
        Dialect::Bigquery => "SELECT 'BigQuery'",
    }
}

impl Database {
    /// Connects and asks the server its version: the first line of it.
    ///
    /// # Errors
    /// The database can't be reached or refuses the login.
    pub async fn version(&self) -> Result<String, Diagnostic> {
        if let Pool::Bigquery(c) = &self.pool {
            // No version to ask: reading the dataset proves the project,
            // the dataset and the credentials.
            c.check_dataset()
                .await
                .map_err(|e| self.bigquery_failed(&e))?;
            return Ok("BigQuery".to_owned());
        }
        let rows = self.text_rows(version_sql(self.dialect), 1).await?;
        let v = rows.into_iter().next().and_then(|r| r.into_iter().next());
        Ok(v.unwrap_or_default()
            .lines()
            .next()
            .unwrap_or_default()
            .trim()
            .to_owned())
    }

    /// Every column of the user's tables and views, in order.
    ///
    /// # Errors
    /// The database can't be reached or refuses the query.
    pub async fn columns(&self) -> Result<Vec<ColumnInfo>, Diagnostic> {
        if let Pool::Bigquery(c) = &self.pool {
            return self.bigquery_columns(c).await;
        }
        let rows = self.text_rows(columns_sql(self.dialect), 4).await?;
        Ok(rows
            .into_iter()
            .map(|mut r| {
                let type_name = r.pop().unwrap_or_default();
                let column = r.pop().unwrap_or_default();
                let table = r.pop().unwrap_or_default();
                let schema = r.pop().unwrap_or_default();
                let value_type = self.dialect.value_type(&type_name);
                ColumnInfo {
                    schema,
                    table,
                    column,
                    type_name,
                    value_type,
                }
            })
            .collect())
    }

    /// The rows of `sql`, each its first `width` columns as text (null as
    /// empty).
    ///
    /// # Errors
    /// No connection, or the query fails.
    async fn text_rows(
        &self,
        sql: &'static str,
        width: usize,
    ) -> Result<Vec<Vec<String>>, Diagnostic> {
        let connect = |e: &dyn std::fmt::Display| self.fail("Could not connect to the database", e);
        let failed = |e: &dyn std::fmt::Display| self.fail("The database refused the query", e);
        /// Reads `width` text columns of each sqlx row.
        fn texts<R: sqlx::Row>(rows: Vec<R>, width: usize) -> Result<Vec<Vec<String>>, sqlx::Error>
        where
            for<'r> Option<String>: sqlx::Decode<'r, R::Database> + sqlx::Type<R::Database>,
            usize: sqlx::ColumnIndex<R>,
        {
            rows.iter()
                .map(|r| {
                    (0..width)
                        .map(|i| Ok(r.try_get::<Option<String>, _>(i)?.unwrap_or_default()))
                        .collect()
                })
                .collect()
        }
        let sql = AssertSqlSafe(sql);
        match &self.pool {
            Pool::Postgres(p) => {
                let rows = sqlx::query(sql)
                    .fetch_all(p)
                    .await
                    .map_err(|e| connect_or(&e, connect, failed))?;
                texts(rows, width).map_err(|e| failed(&e))
            }
            Pool::Mysql(p) => {
                let rows = sqlx::query(sql)
                    .fetch_all(p)
                    .await
                    .map_err(|e| connect_or(&e, connect, failed))?;
                texts(rows, width).map_err(|e| failed(&e))
            }
            Pool::Sqlite(p) => {
                let rows = sqlx::query(sql)
                    .fetch_all(p)
                    .await
                    .map_err(|e| connect_or(&e, connect, failed))?;
                texts(rows, width).map_err(|e| failed(&e))
            }
            Pool::Sqlserver(p) => {
                let mut conn = p.get().await.map_err(|e| connect(&e))?;
                // Catalog reads can be chosen as a deadlock victim while
                // another session changes tables; the server asks to rerun.
                let mut left = DEADLOCK_RERUNS;
                let rows = loop {
                    match catalog_rows(&mut conn, sql.0).await {
                        Err(e) if left > 0 && rerunnable(&e) => left -= 1,
                        done => break done.map_err(|e| failed(&e))?,
                    }
                };
                rows.iter()
                    .map(|r| {
                        (0..width)
                            .map(|i| {
                                r.try_get::<&str, _>(i)
                                    .map(|v| v.unwrap_or_default().to_owned())
                                    .map_err(|e| failed(&e))
                            })
                            .collect()
                    })
                    .collect()
            }
            Pool::Clickhouse(c) => clickhouse::text_rows(c, sql.0, &[], width)
                .await
                .map_err(|e| clickhouse_failed(&e, connect, failed)),
            Pool::Snowflake(c) => snowflake::text_rows(c, sql.0, &[], width)
                .await
                .map_err(|e| snowflake_failed(&e, connect, failed)),
            Pool::Bigquery(c) => bigquery::text_rows(c, sql.0, &[], width)
                .await
                .map_err(|e| bigquery_failed(&e, connect, failed)),
        }
    }

    /// The problem for a failed BigQuery catalog request.
    fn bigquery_failed(&self, e: &bigquery::Error) -> Diagnostic {
        bigquery_failed(
            e,
            |e| self.fail("Could not connect to the database", e),
            |e| self.fail("The database refused the query", e),
        )
    }

    /// Every column of the tables and views of the connection's dataset,
    /// through the API: tables in listed order, columns in table order.
    ///
    /// # Errors
    /// The server can't be reached or refuses a request.
    async fn bigquery_columns(&self, c: &bigquery::Client) -> Result<Vec<ColumnInfo>, Diagnostic> {
        let mut out = Vec::new();
        let tables = c.tables(None).await.map_err(|e| self.bigquery_failed(&e))?;
        for table in tables {
            // A table dropped between the list and the look is skipped.
            let Some(info) = c
                .table(None, &table)
                .await
                .map_err(|e| self.bigquery_failed(&e))?
            else {
                continue;
            };
            for f in info.columns() {
                let type_name = f.sql_type();
                out.push(ColumnInfo {
                    schema: c.dataset().to_owned(),
                    table: table.clone(),
                    column: f.name.clone(),
                    value_type: self.dialect.value_type(&type_name),
                    type_name,
                });
            }
        }
        Ok(out)
    }
}

/// `connect` for a BigQuery API that couldn't be reached, `failed` for
/// the rest.
pub(crate) fn bigquery_failed(
    e: &bigquery::Error,
    connect: impl Fn(&dyn std::fmt::Display) -> Diagnostic,
    failed: impl Fn(&dyn std::fmt::Display) -> Diagnostic,
) -> Diagnostic {
    if bigquery::unreachable(e) {
        connect(e)
    } else {
        failed(e)
    }
}

/// `connect` for a ClickHouse server that couldn't be reached, `failed`
/// for the rest.
pub(crate) fn clickhouse_failed(
    e: &::clickhouse::error::Error,
    connect: impl Fn(&dyn std::fmt::Display) -> Diagnostic,
    failed: impl Fn(&dyn std::fmt::Display) -> Diagnostic,
) -> Diagnostic {
    if clickhouse::unreachable(e) {
        connect(e)
    } else {
        failed(e)
    }
}

/// `connect` for a Snowflake account that couldn't be reached, `failed`
/// for the rest.
pub(crate) fn snowflake_failed(
    e: &snowflake::Error,
    connect: impl Fn(&dyn std::fmt::Display) -> Diagnostic,
    failed: impl Fn(&dyn std::fmt::Display) -> Diagnostic,
) -> Diagnostic {
    if snowflake::unreachable(e) {
        connect(e)
    } else {
        failed(e)
    }
}

/// How many times a read the server ended as a deadlock victim is rerun.
pub(super) const DEADLOCK_RERUNS: usize = 3;

/// Whether a failed read may simply be run again: the server chose it as
/// a deadlock victim and asks for a rerun.
pub(super) fn rerunnable(e: &tiberius::error::Error) -> bool {
    e.is_deadlock()
}

/// All rows of `sql` on one SQL Server connection.
///
/// # Errors
/// The server refuses the query or the rows can't be read.
async fn catalog_rows(
    conn: &mut SqlServerClient,
    sql: &str,
) -> Result<Vec<tiberius::Row>, tiberius::error::Error> {
    conn.simple_query(sql)
        .await?
        .into_row_stream()
        .try_collect()
        .await
}

/// `connect` for errors reaching the database, `failed` for the rest.
pub(super) fn connect_or(
    e: &sqlx::Error,
    connect: impl Fn(&dyn std::fmt::Display) -> Diagnostic,
    failed: impl Fn(&dyn std::fmt::Display) -> Diagnostic,
) -> Diagnostic {
    match e {
        sqlx::Error::Database(_) | sqlx::Error::ColumnDecode { .. } => failed(e),
        _ => connect(e),
    }
}
