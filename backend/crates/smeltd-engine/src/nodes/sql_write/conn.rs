//! An open transaction on a MySQL, MariaDB, SQLite or SQL Server database,
//! or a ClickHouse, Snowflake or BigQuery session (which have none), and the
//! statements the writing nodes run in it.

use smeltd_core::{Diagnostic, KeyPath};
use sqlx::{AssertSqlSafe, MySql, Sqlite, Transaction};

use super::bind::{Cols, InsertCache, add_mysql, add_sqlite, bind_sqlserver, rows_per_statement};
use super::keyed::{drop_temp, literal, temp_name};
use super::{bigquery as bq, bulk, clickhouse as ch, snowflake as sf};
use crate::connections::clickhouse::{execute, text_rows, unreachable};
use crate::connections::{Database, Pool, SqlServerManager as Manager};
use crate::connections::{bigquery, snowflake};
use crate::dialect::Dialect;
use crate::nodes::db_source::connect_failed;
use crate::nodes::postgres::plan::TableColumn;
use crate::nodes::table_input::{
    Sink, read_bigquery, read_clickhouse, read_mysql, read_snowflake, read_sqlite, read_sqlserver,
};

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
    /// ClickHouse: no transaction, every statement kept as it runs.
    Clickhouse(Box<Session>),
    /// Snowflake: no transaction, every statement kept as it runs.
    Snowflake(Box<SnowflakeSession>),
    /// BigQuery: no transaction, every statement kept as it runs.
    Bigquery(Box<BigquerySession>),
}

/// What a BigQuery write holds: the client and the tables it made.
pub(crate) struct BigquerySession {
    /// The client.
    client: bigquery::Client,
    /// Tables made for the work, quoted; dropped at the end.
    temps: Vec<String>,
}

/// What a Snowflake write holds: the client and the tables it made.
pub(crate) struct SnowflakeSession {
    /// The client.
    client: snowflake::Client,
    /// Tables made for the work, quoted; dropped at the end.
    temps: Vec<String>,
}

/// What a ClickHouse write holds: the client and the tables it made.
pub(crate) struct Session {
    /// The client.
    client: clickhouse::Client,
    /// The connection's database, which temporary tables go in.
    database: String,
    /// Temporary tables made, as named in statements; dropped at the end.
    temps: Vec<String>,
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
                let mut c = p.get_owned().await.map_err(|e| connect_failed(db, e))?;
                c.simple_query("SET XACT_ABORT ON; BEGIN TRANSACTION")
                    .await
                    .map_err(|e| failed(&e))?
                    .into_results()
                    .await
                    .map_err(|e| failed(&e))?;
                Self::Sqlserver(Box::new(c))
            }
            Pool::Clickhouse(client) => {
                let database = match client.database() {
                    Some(d) => d.to_owned(),
                    None => {
                        let rows = text_rows(client, "SELECT currentDatabase()", &[], 1)
                            .await
                            .map_err(|e| ch_failed(db, &e, &failed))?;
                        rows.first()
                            .and_then(|r| r.first())
                            .cloned()
                            .unwrap_or_default()
                    }
                };
                Self::Clickhouse(Box::new(Session {
                    client: (**client).clone(),
                    database,
                    temps: Vec::new(),
                }))
            }
            Pool::Snowflake(client) => Self::Snowflake(Box::new(SnowflakeSession {
                client: (**client).clone(),
                temps: Vec::new(),
            })),
            Pool::Bigquery(client) => Self::Bigquery(Box::new(BigquerySession {
                client: (**client).clone(),
                temps: Vec::new(),
            })),
            Pool::Postgres(_) => unreachable!("PostgreSQL writes through its copy"),
        })
    }

    /// A temporary table for `table`'s work, named after `name` and
    /// labelled as `table` in messages. On ClickHouse, Snowflake and
    /// BigQuery it is a plain table (in the connection's database, schema
    /// or dataset) with a
    /// unique name, dropped when the work ends either way.
    pub(crate) fn temp(&mut self, name: &str, table: &Table) -> Table {
        let dialect = self.dialect();
        let mut t = Table::new(None, &temp_name(dialect, name));
        if let Self::Clickhouse(s) = self {
            t.schema = Some(s.database.clone());
            s.temps.push(dialect.table(t.schema.as_deref(), &t.name));
        }
        if let Self::Snowflake(s) = self {
            s.temps.push(dialect.quote(&t.name));
        }
        if let Self::Bigquery(s) = self {
            s.temps.push(dialect.quote(&t.name));
        }
        t.label.clone_from(&table.label);
        t
    }

    /// The SQL this connection speaks.
    pub(crate) const fn dialect(&self) -> Dialect {
        match self {
            Self::Mysql(_) => Dialect::Mysql,
            Self::Sqlite(_) => Dialect::Sqlite,
            Self::Sqlserver(_) => Dialect::Sqlserver,
            Self::Clickhouse(_) => Dialect::Clickhouse,
            Self::Snowflake(_) => Dialect::Snowflake,
            Self::Bigquery(_) => Dialect::Bigquery,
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
            Self::Clickhouse(s) => {
                execute(&s.client, sql).await.map_err(|e| failed(&e))?;
            }
            Self::Snowflake(s) => {
                snowflake::execute(&s.client, sql)
                    .await
                    .map_err(|e| failed(&e))?;
            }
            Self::Bigquery(s) => {
                bigquery::execute(&s.client, sql)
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
            Self::Clickhouse(s) => {
                let rows = text_rows(&s.client, sql, &[], 1)
                    .await
                    .map_err(|e| failed(&e))?;
                match rows.first().and_then(|r| r.first()) {
                    Some(v) if !v.is_empty() => v.parse().map_err(|e| failed(&e)),
                    _ => Ok(0),
                }
            }
            Self::Snowflake(s) => {
                let rows = snowflake::text_rows(&s.client, sql, &[], 1)
                    .await
                    .map_err(|e| failed(&e))?;
                match rows.first().and_then(|r| r.first()) {
                    Some(v) if !v.is_empty() => v.parse().map_err(|e| failed(&e)),
                    _ => Ok(0),
                }
            }
            Self::Bigquery(s) => {
                let rows = bigquery::text_rows(&s.client, sql, &[], 1)
                    .await
                    .map_err(|e| failed(&e))?;
                match rows.first().and_then(|r| r.first()) {
                    Some(v) if !v.is_empty() => v.parse().map_err(|e| failed(&e)),
                    _ => Ok(0),
                }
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
            Self::Clickhouse(s) => text_rows(
                &s.client,
                "SELECT name, type FROM system.columns WHERE table = {p1:String} \
                 AND database = coalesce({p2:Nullable(String)}, currentDatabase()) \
                 ORDER BY position",
                &[Some(table.name.clone()), table.schema.clone()],
                2,
            )
            .await
            .map_err(|e| failed(&e))?
            .into_iter()
            .map(|mut r| {
                let ty = r.pop().unwrap_or_default();
                (r.pop().unwrap_or_default(), ty)
            })
            .collect(),
            Self::Snowflake(s) => {
                let target = Dialect::Snowflake.table(schema, &table.name);
                match snowflake::text_rows(&s.client, &format!("DESCRIBE TABLE {target}"), &[], 2)
                    .await
                {
                    Ok(rows) => rows
                        .into_iter()
                        .map(|mut r| {
                            let ty = r.pop().unwrap_or_default();
                            (r.pop().unwrap_or_default(), ty)
                        })
                        .collect(),
                    Err(e) if sf::missing(&e) => Vec::new(),
                    Err(e) => return Err(failed(&e)),
                }
            }
            Self::Bigquery(s) => s
                .client
                .table(schema, &table.name)
                .await
                .map_err(|e| failed(&e))?
                .map(|t| {
                    t.columns()
                        .iter()
                        .map(|f| (f.name.clone(), f.sql_type()))
                        .collect()
                })
                .unwrap_or_default(),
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
            Self::Clickhouse(s) => read_clickhouse(&s.client, sql, sink).await,
            Self::Snowflake(s) => read_snowflake(&s.client, sql, sink).await,
            Self::Bigquery(s) => read_bigquery(&s.client, sql, sink).await,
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
    /// the `columns` of `table`: SQL Server bulk loads it when every value
    /// fits its column as is; otherwise statements of as many rows as fit.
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
        if let Self::Clickhouse(_) = self {
            return self.insert_clickhouse(table, columns, batch, cache).await;
        }
        if let Self::Snowflake(_) = self {
            return self.insert_snowflake(table, columns, batch, cache).await;
        }
        if let Self::Bigquery(_) = self {
            return self.insert_bigquery(table, columns, batch, cache).await;
        }
        let dialect = self.dialect();
        let cols = Cols::new(batch)?;
        let per = rows_per_statement(dialect, columns.len());
        let target = dialect.table(table.schema.as_deref(), &table.name);
        let failed = |e: &dyn std::fmt::Display| table.failed("Writing to table", e);
        if let Self::Sqlserver(conn) = self {
            let rows = batch.num_rows();
            let loaded = bulk::write(conn, &target, columns, &cols, &mut cache.bulk, rows);
            if let Some(n) = loaded.await.map_err(|e| failed(&e))? {
                return Ok(n);
            }
        }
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
                Self::Clickhouse(_) | Self::Snowflake(_) | Self::Bigquery(_) => {
                    unreachable!("ClickHouse, Snowflake and BigQuery write above")
                }
            };
            start += rows;
        }
        Ok(written)
    }

    /// Writes `batch` to the `columns` of ClickHouse `table` as one Arrow
    /// insert, cast on the server to the column types (described once per
    /// table and columns, kept in `cache`).
    ///
    /// # Errors
    /// A column is missing, or the server refuses the insert (a value that
    /// doesn't fit its column fails it whole).
    async fn insert_clickhouse(
        &mut self,
        table: &Table,
        columns: &[String],
        batch: &arrow_array::RecordBatch,
        cache: &mut InsertCache,
    ) -> Result<u64, Diagnostic> {
        let target = Dialect::Clickhouse.table(table.schema.as_deref(), &table.name);
        let inputs: Vec<arrow_schema::DataType> = batch
            .schema()
            .fields()
            .iter()
            .map(|f| f.data_type().clone())
            .collect();
        let key = (target.clone(), columns.to_vec(), inputs.clone());
        if cache.clickhouse.as_ref().is_none_or(|(k, ..)| *k != key) {
            let known = self.columns(table).await?;
            let mut typed = Vec::with_capacity(columns.len());
            for c in columns {
                let col = known.iter().find(|k| &k.name == c).ok_or_else(|| {
                    table.failed(
                        "Writing to table",
                        format!("the table has no column {}", literal(c)),
                    )
                })?;
                typed.push((c.clone(), col.type_name.clone()));
            }
            let refs: Vec<&arrow_schema::DataType> = inputs.iter().collect();
            let sql = ch::insert_sql(&target, &typed, &refs)?;
            cache.clickhouse = Some((key, sql, ch::needs_time(&typed)));
        }
        let Some((_, sql, time)) = &cache.clickhouse else {
            unreachable!("set above");
        };
        let Self::Clickhouse(s) = self else {
            unreachable!("only called on ClickHouse");
        };
        if batch.num_rows() == 0 {
            return Ok(0);
        }
        let input = ch::for_input(batch)?;
        ch::write(&s.client, sql, *time, &input)
            .await
            .map_err(|e| table.failed("Writing to table", e))?;
        Ok(batch.num_rows() as u64)
    }

    /// Writes `batch` to the `columns` of Snowflake `table`: statements of
    /// as many rows as fit, each value bound as text and cast on the
    /// server to its column's type (described once per table, columns and
    /// incoming types, kept in `cache`).
    ///
    /// # Errors
    /// A column is missing, a value can't be bound, or the server refuses
    /// a statement (a value that doesn't fit its column fails it whole).
    async fn insert_snowflake(
        &mut self,
        table: &Table,
        columns: &[String],
        batch: &arrow_array::RecordBatch,
        cache: &mut InsertCache,
    ) -> Result<u64, Diagnostic> {
        let target = Dialect::Snowflake.table(table.schema.as_deref(), &table.name);
        let inputs: Vec<arrow_schema::DataType> = batch
            .schema()
            .fields()
            .iter()
            .map(|f| f.data_type().clone())
            .collect();
        let key = (target.clone(), columns.to_vec(), inputs.clone());
        if cache.snowflake.as_ref().is_none_or(|i| i.key != key) {
            let known = self.columns(table).await?;
            let mut typed = Vec::with_capacity(columns.len());
            for c in columns {
                let col = known.iter().find(|k| &k.name == c).ok_or_else(|| {
                    table.failed(
                        "Writing to table",
                        format!("the table has no column {}", sf::literal(c)),
                    )
                })?;
                typed.push((c.clone(), col.type_name.clone()));
            }
            cache.snowflake = Some(sf::Insert::new(&target, &typed, &inputs));
        }
        let Some(insert) = &cache.snowflake else {
            unreachable!("set above");
        };
        let Self::Snowflake(s) = self else {
            unreachable!("only called on Snowflake");
        };
        let failed = |e: &dyn std::fmt::Display| table.failed("Writing to table", e);
        let cols = Cols::new(batch)?;
        let per = rows_per_statement(Dialect::Snowflake, columns.len());
        let mut written = 0;
        let mut start = 0;
        let mut values = Vec::with_capacity(per * columns.len());
        while start < batch.num_rows() {
            let rows = per.min(batch.num_rows() - start);
            values.clear();
            for row in start..start + rows {
                for col in &cols.0 {
                    values.push(col.snowflake_text(row).map_err(|e| failed(&e))?);
                }
            }
            written += s
                .client
                .run(&insert.sql(rows), &values)
                .await
                .map_err(|e| failed(&sf::unfit(&e)))?
                .changed();
            start += rows;
        }
        Ok(written)
    }

    /// Writes `batch` to the `columns` of BigQuery `table`: statements of
    /// as many rows as fit, each value a text parameter cast on the server
    /// to its column's type (described once per table, columns and
    /// incoming types, kept in `cache`). BigQuery doesn't always say how
    /// many rows an insert added, so the rows sent are counted.
    ///
    /// # Errors
    /// A column is missing, a value can't be bound, or the server refuses
    /// a statement (a value that doesn't fit its column fails it whole).
    async fn insert_bigquery(
        &mut self,
        table: &Table,
        columns: &[String],
        batch: &arrow_array::RecordBatch,
        cache: &mut InsertCache,
    ) -> Result<u64, Diagnostic> {
        let target = Dialect::Bigquery.table(table.schema.as_deref(), &table.name);
        let inputs: Vec<arrow_schema::DataType> = batch
            .schema()
            .fields()
            .iter()
            .map(|f| f.data_type().clone())
            .collect();
        let key = (target.clone(), columns.to_vec(), inputs.clone());
        if cache.bigquery.as_ref().is_none_or(|i| i.key != key) {
            let known = self.columns(table).await?;
            let mut typed = Vec::with_capacity(columns.len());
            for c in columns {
                let col = known.iter().find(|k| &k.name == c).ok_or_else(|| {
                    table.failed(
                        "Writing to table",
                        format!("the table has no column {}", bq::literal(c)),
                    )
                })?;
                typed.push((c.clone(), col.type_name.clone()));
            }
            cache.bigquery = Some(bq::Insert::new(&target, &typed, &inputs));
        }
        let Some(insert) = &cache.bigquery else {
            unreachable!("set above");
        };
        let Self::Bigquery(s) = self else {
            unreachable!("only called on BigQuery");
        };
        let failed = |e: &dyn std::fmt::Display| table.failed("Writing to table", e);
        let cols = Cols::new(batch)?;
        let per = rows_per_statement(Dialect::Bigquery, columns.len());
        let mut start = 0;
        let mut values = Vec::with_capacity(per * columns.len());
        while start < batch.num_rows() {
            let rows = per.min(batch.num_rows() - start);
            values.clear();
            for row in start..start + rows {
                for col in &cols.0 {
                    values.push(col.snowflake_text(row).map_err(|e| failed(&e))?);
                }
            }
            s.client
                .run(&insert.sql(rows), &values)
                .await
                .map_err(|e| failed(&bq::unfit(&e)))?;
            start += rows;
        }
        Ok(batch.num_rows() as u64)
    }

    /// Commits the transaction. ClickHouse, Snowflake and BigQuery kept each
    /// statement already; their temporary tables are dropped.
    ///
    /// # Errors
    /// The database refuses the commit; nothing is kept then.
    pub(crate) async fn commit(self, table: &Table) -> Result<(), Diagnostic> {
        let failed = |e: &dyn std::fmt::Display| table.failed("Writing to table", e);
        match self {
            Self::Clickhouse(s) => {
                for t in &s.temps {
                    execute(&s.client, &drop_temp(Dialect::Clickhouse, t))
                        .await
                        .map_err(|e| failed(&e))?;
                }
                Ok(())
            }
            Self::Snowflake(s) => {
                for t in &s.temps {
                    snowflake::execute(&s.client, &drop_temp(Dialect::Snowflake, t))
                        .await
                        .map_err(|e| failed(&e))?;
                }
                Ok(())
            }
            Self::Bigquery(s) => {
                for t in &s.temps {
                    bigquery::execute(&s.client, &drop_temp(Dialect::Bigquery, t))
                        .await
                        .map_err(|e| failed(&e))?;
                }
                Ok(())
            }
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
    /// connection is gone, which undoes it too. ClickHouse can't undo:
    /// a change still running from a temporary table is stopped, and the
    /// temporary tables dropped. Snowflake and BigQuery can't undo either;
    /// their temporary tables are dropped.
    pub(crate) async fn rollback(self) {
        match self {
            Self::Clickhouse(s) => {
                for t in &s.temps {
                    let name = t.rsplit('.').next().unwrap_or(t).trim_matches('`');
                    let kill = format!(
                        "KILL MUTATION WHERE position(command, {}) > 0 AND NOT is_done SYNC",
                        literal(name)
                    );
                    let _ = execute(&s.client, &kill).await;
                    let _ = execute(&s.client, &drop_temp(Dialect::Clickhouse, t)).await;
                }
            }
            Self::Snowflake(s) => {
                for t in &s.temps {
                    let drop = drop_temp(Dialect::Snowflake, t);
                    let _ = snowflake::execute(&s.client, &drop).await;
                }
            }
            Self::Bigquery(s) => {
                for t in &s.temps {
                    let drop = drop_temp(Dialect::Bigquery, t);
                    let _ = bigquery::execute(&s.client, &drop).await;
                }
            }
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

/// The problem for a ClickHouse failure while starting work on `db`:
/// unreachable, or refused (`failed`).
fn ch_failed(
    db: &Database,
    e: &clickhouse::error::Error,
    failed: &impl Fn(&dyn std::fmt::Display) -> Diagnostic,
) -> Diagnostic {
    if unreachable(e) {
        connect_failed(db, e)
    } else {
        failed(e)
    }
}
