//! An open transaction on a MySQL, MariaDB, SQLite or SQL Server database,
//! and the statements the writing nodes run in it.

use std::sync::Arc;

use smeltd_core::{Diagnostic, KeyPath};
use sqlx::{AssertSqlSafe, MySql, Sqlite, Transaction};

use super::bind::{Cols, add_mysql, add_sqlite, bind_sqlserver, insert_sql, rows_per_statement};
use crate::connections::{Database, Pool, SqlServerManager as Manager};
use crate::dialect::Dialect;
use crate::nodes::postgres::plan::TableColumn;
use crate::nodes::table_input::{Sink, read_mysql, read_sqlite, read_sqlserver};

/// A table of a database, named for statements and for messages.
#[derive(Debug, Clone)]
pub(crate) struct Table {
    /// Schema (or MySQL database) the table is in; the connection's own
    /// when `None`.
    pub schema: Option<String>,
    /// Table name.
    pub name: String,
    /// As written in messages (`sales.orders`).
    pub label: String,
}

impl Table {
    /// `name` in `schema`.
    pub(crate) fn new(schema: Option<&str>, name: &str) -> Self {
        Self {
            schema: schema.map(str::to_owned),
            name: name.to_owned(),
            label: schema.map_or_else(|| name.to_owned(), |s| format!("{s}.{name}")),
        }
    }

    /// The failure of `what` on the table, pointed at `table`, with the
    /// driver's words as detail.
    pub(crate) fn failed(&self, what: &str, e: impl std::fmt::Display) -> Diagnostic {
        Diagnostic::error(format!("{what} \"{}\" failed.", self.label))
            .with_detail(e.to_string())
            .at_path(KeyPath::root().key("table"))
    }
}

/// One connection in an open transaction.
pub(crate) enum Conn {
    /// MySQL or MariaDB.
    Mysql(Transaction<'static, MySql>),
    /// SQLite.
    Sqlite(Transaction<'static, Sqlite>),
    /// SQL Server, inside `BEGIN TRANSACTION`.
    Sqlserver(Box<bb8::PooledConnection<'static, Manager>>),
}

/// An insert statement made once and run many times.
struct Insert {
    /// Rows it carries.
    rows: usize,
    /// The statement.
    sql: Arc<str>,
}

impl Conn {
    /// Takes a connection from `db` and opens a transaction on it; `what`
    /// names the work in messages (`Writing to table`).
    ///
    /// # Errors
    /// The database can't be reached or refuses the transaction.
    pub(crate) async fn begin(
        db: &Database,
        table: &Table,
        what: &str,
    ) -> Result<Self, Diagnostic> {
        let failed = |e: &dyn std::fmt::Display| table.failed(what, e);
        Ok(match &db.pool {
            Pool::Mysql(p) => Self::Mysql(p.begin().await.map_err(|e| failed(&e))?),
            Pool::Sqlite(p) => Self::Sqlite(p.begin().await.map_err(|e| failed(&e))?),
            Pool::Sqlserver(p) => {
                let mut c = p
                    .get_owned()
                    .await
                    .map_err(|e| crate::nodes::db_source::connect_failed(db, e))?;
                c.simple_query("SET XACT_ABORT ON; BEGIN TRANSACTION")
                    .await
                    .map_err(|e| failed(&e))?
                    .into_results()
                    .await
                    .map_err(|e| failed(&e))?;
                Self::Sqlserver(Box::new(c))
            }
            Pool::Postgres(_) => unreachable!("PostgreSQL writes through its copy"),
        })
    }

    /// The SQL this connection speaks.
    pub(crate) const fn dialect(&self) -> Dialect {
        match self {
            Self::Mysql(_) => Dialect::Mysql,
            Self::Sqlite(_) => Dialect::Sqlite,
            Self::Sqlserver(_) => Dialect::Sqlserver,
        }
    }

    /// Runs `sql`, a statement without parameters or rows.
    ///
    /// # Errors
    /// The database refuses it.
    pub(crate) async fn run(
        &mut self,
        sql: &str,
        table: &Table,
        what: &str,
    ) -> Result<(), Diagnostic> {
        let failed = |e: &dyn std::fmt::Display| table.failed(what, e);
        match self {
            Self::Mysql(c) => {
                sqlx::raw_sql(AssertSqlSafe(sql.to_owned()))
                    .execute(&mut **c)
                    .await
                    .map_err(|e| failed(&e))?;
            }
            Self::Sqlite(c) => {
                sqlx::raw_sql(AssertSqlSafe(sql.to_owned()))
                    .execute(&mut **c)
                    .await
                    .map_err(|e| failed(&e))?;
            }
            Self::Sqlserver(c) => {
                c.simple_query(sql)
                    .await
                    .map_err(|e| failed(&e))?
                    .into_results()
                    .await
                    .map_err(|e| failed(&e))?;
            }
        }
        Ok(())
    }

    /// Runs `sql`, a query of one integer and no parameters, for `table`.
    ///
    /// # Errors
    /// The database refuses it.
    pub(crate) async fn count(&mut self, sql: &str, table: &Table) -> Result<i64, Diagnostic> {
        let failed = |e: &dyn std::fmt::Display| table.failed("Matching keys in table", e);
        match self {
            Self::Mysql(c) => sqlx::query_scalar(AssertSqlSafe(sql.to_owned()))
                .fetch_one(&mut **c)
                .await
                .map_err(|e| failed(&e)),
            Self::Sqlite(c) => sqlx::query_scalar(AssertSqlSafe(sql.to_owned()))
                .fetch_one(&mut **c)
                .await
                .map_err(|e| failed(&e)),
            Self::Sqlserver(c) => {
                let row = c
                    .simple_query(sql)
                    .await
                    .map_err(|e| failed(&e))?
                    .into_row()
                    .await
                    .map_err(|e| failed(&e))?;
                // COUNT(*) is an int on SQL Server.
                Ok(row.and_then(|r| r.get::<i32, _>(0)).map_or(0, i64::from))
            }
        }
    }

    /// The columns of `table`, in order, as the database names their types.
    ///
    /// # Errors
    /// The table doesn't exist, or the database can't list its columns.
    pub(crate) async fn columns(&mut self, table: &Table) -> Result<Vec<TableColumn>, Diagnostic> {
        let failed = |e: &dyn std::fmt::Display| table.failed("Reading the columns of table", e);
        let schema = table.schema.as_deref();
        let rows: Vec<(String, String)> = match self {
            Self::Mysql(c) => sqlx::query_as(
                "SELECT CAST(column_name AS CHAR), CAST(data_type AS CHAR) \
                 FROM information_schema.columns \
                 WHERE table_schema = COALESCE(?, DATABASE()) AND table_name = ? \
                 ORDER BY ordinal_position",
            )
            .bind(schema)
            .bind(&table.name)
            .fetch_all(&mut **c)
            .await
            .map_err(|e| failed(&e))?,
            Self::Sqlite(c) => sqlx::query_as(
                "SELECT name, type FROM pragma_table_info(?, COALESCE(?, 'main')) ORDER BY cid",
            )
            .bind(&table.name)
            .bind(schema)
            .fetch_all(&mut **c)
            .await
            .map_err(|e| failed(&e))?,
            Self::Sqlserver(c) => {
                let rows = c
                    .query(
                        "SELECT COLUMN_NAME, DATA_TYPE FROM INFORMATION_SCHEMA.COLUMNS \
                         WHERE TABLE_SCHEMA = COALESCE(@P1, SCHEMA_NAME()) AND TABLE_NAME = @P2 \
                         ORDER BY ORDINAL_POSITION",
                        &[&schema, &table.name.as_str()],
                    )
                    .await
                    .map_err(|e| failed(&e))?
                    .into_first_result()
                    .await
                    .map_err(|e| failed(&e))?;
                rows.iter()
                    .map(|r| {
                        let text = |i: usize| -> String {
                            r.get::<&str, _>(i).unwrap_or_default().to_owned()
                        };
                        (text(0), text(1))
                    })
                    .collect()
            }
        };
        if rows.is_empty() {
            return Err(
                Diagnostic::error(format!("Table \"{}\" doesn't exist.", table.label))
                    .at_path(KeyPath::root().key("table")),
            );
        }
        Ok(rows
            .into_iter()
            .map(|(name, type_name)| TableColumn { name, type_name })
            .collect())
    }

    /// Runs query `sql` and hands its rows to `sink` in batches, typed as
    /// `table_input` types them. `what` and `table` name the work in
    /// messages.
    ///
    /// # Errors
    /// The query fails or returns a column that can't be read.
    pub(crate) async fn read(
        &mut self,
        sql: &str,
        sink: &mut impl Sink,
        table: &Table,
        what: &str,
    ) -> Result<(), Diagnostic> {
        let read = match self {
            Self::Mysql(c) => read_mysql(c, sql, sink).await,
            Self::Sqlite(c) => read_sqlite(c, sql, sink).await,
            Self::Sqlserver(c) => read_sqlserver(c, sql, sink).await,
        };
        read.map_err(|d| {
            let cause = match d.detail {
                Some(detail) => format!("{} {detail}", d.summary),
                None => d.summary,
            };
            table.failed(what, cause)
        })
    }

    /// Inserts every row of `batch` (converted to the column types) into
    /// the `columns` of `table`, in statements of as many rows as fit.
    ///
    /// # Errors
    /// The database refuses a statement.
    pub(crate) async fn insert(
        &mut self,
        table: &Table,
        columns: &[String],
        batch: &arrow_array::RecordBatch,
        cache: &mut InsertCache,
    ) -> Result<u64, Diagnostic> {
        let dialect = self.dialect();
        let cols = Cols::new(batch)?;
        let per = rows_per_statement(dialect, columns.len());
        let target = dialect.table(table.schema.as_deref(), &table.name);
        let failed = |e: &dyn std::fmt::Display| table.failed("Writing to table", e);
        let mut written = 0;
        let mut start = 0;
        while start < batch.num_rows() {
            let rows = per.min(batch.num_rows() - start);
            let sql = cache.get(dialect, &target, columns, rows);
            let range = start..start + rows;
            written += match self {
                Self::Mysql(c) => {
                    let mut args = sqlx::mysql::MySqlArguments::default();
                    for row in range {
                        for col in &cols.0 {
                            add_mysql(&mut args, col, row).map_err(|e| failed(&e))?;
                        }
                    }
                    sqlx::query_with(AssertSqlSafe(sql), args)
                        .execute(&mut **c)
                        .await
                        .map_err(|e| failed(&e))?
                        .rows_affected()
                }
                Self::Sqlite(c) => {
                    let mut args = sqlx::sqlite::SqliteArguments::default();
                    for row in range {
                        for col in &cols.0 {
                            add_sqlite(&mut args, col, row).map_err(|e| failed(&e))?;
                        }
                    }
                    sqlx::query_with(AssertSqlSafe(sql), args)
                        .execute(&mut **c)
                        .await
                        .map_err(|e| failed(&e))?
                        .rows_affected()
                }
                Self::Sqlserver(c) => {
                    let mut q = tiberius::Query::new(sql.to_string());
                    for row in range {
                        for col in &cols.0 {
                            bind_sqlserver(&mut q, col, row);
                        }
                    }
                    q.execute(&mut **c).await.map_err(|e| failed(&e))?.total()
                }
            };
            start += rows;
        }
        Ok(written)
    }

    /// Commits the transaction.
    ///
    /// # Errors
    /// The database refuses the commit; nothing is kept then.
    pub(crate) async fn commit(self, table: &Table) -> Result<(), Diagnostic> {
        let failed = |e: &dyn std::fmt::Display| table.failed("Writing to table", e);
        match self {
            Self::Mysql(c) => c.commit().await.map_err(|e| failed(&e)),
            Self::Sqlite(c) => c.commit().await.map_err(|e| failed(&e)),
            Self::Sqlserver(mut c) => {
                c.simple_query("COMMIT TRANSACTION")
                    .await
                    .map_err(|e| failed(&e))?
                    .into_results()
                    .await
                    .map_err(|e| failed(&e))?;
                Ok(())
            }
        }
    }

    /// Undoes the transaction. sqlx transactions roll back when dropped;
    /// SQL Server needs the statement, and a failure only means the
    /// connection is gone, which undoes it too.
    pub(crate) async fn rollback(self) {
        match self {
            Self::Mysql(c) => {
                let _ = c.rollback().await;
            }
            Self::Sqlite(c) => {
                let _ = c.rollback().await;
            }
            Self::Sqlserver(mut c) => {
                if let Ok(s) = c
                    .simple_query("IF @@TRANCOUNT > 0 ROLLBACK TRANSACTION")
                    .await
                {
                    let _ = s.into_results().await;
                }
            }
        }
    }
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
}

impl InsertCache {
    /// The statement inserting `rows` rows into `columns` of `target`.
    fn get(&mut self, dialect: Dialect, target: &str, columns: &[String], rows: usize) -> Arc<str> {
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
