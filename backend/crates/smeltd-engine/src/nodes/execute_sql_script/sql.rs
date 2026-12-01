//! Running `execute_sql_script` on MySQL, MariaDB, SQLite, SQL Server,
//! ClickHouse, Snowflake or BigQuery: one pooled connection, a transaction around everything
//! when asked, and the SQL once or per record.
//!
//! These databases don't say a parameter's type, so each field binds as
//! its own type and the database converts it. ClickHouse has no
//! transactions (each statement is kept as it runs) and names its
//! parameters `{p1:Type}`, `{p2:Type}`...; values go as text the server
//! parses as the type written there. Snowflake has no transactions here
//! either (its SQL API runs one statement per request); a script runs
//! statement by statement, and parameters are `?`, bound as text.
//! BigQuery likewise: no transactions, one job per statement, `?`
//! parameters passed as text.

use std::ops::{Deref, DerefMut};

use arrow_array::RecordBatch;
use arrow_schema::Field;
use smeltd_core::{Diagnostic, KeyPath, ValueType};
use sqlx::pool::PoolConnection;
use sqlx::{
    AssertSqlSafe, Executor as _, MySql, SqlSafeStr as _, Sqlite, Statement as _, Transaction,
};

use super::Checked;
use super::run::failed;
use crate::connections::clickhouse::{execute, query};
use crate::connections::split;
use crate::connections::{Database, Pool, SqlServerManager};
use crate::connections::{bigquery, snowflake};
use crate::nodes::db_source::connect_failed;
use crate::nodes::plan_cache::PlanCache;
use crate::nodes::postgres::plan::{Pick, Plan, TableColumn, Target};
use crate::nodes::sql_write::{Cols, add_mysql, add_sqlite, bind_sqlserver};
use crate::pipeline::NodeIo;
use crate::types;
use datafusion::sql::sqlparser::dialect::{
    BigQueryDialect, ClickHouseDialect, Dialect as SqlDialect, SnowflakeDialect,
};
use datafusion::sql::sqlparser::tokenizer::{Token, Tokenizer};

/// A sqlx connection, inside a transaction or not.
enum Held<DB: sqlx::Database> {
    /// In an open transaction, rolled back when dropped.
    Tx(Transaction<'static, DB>),
    /// Each statement committed on its own.
    Plain(PoolConnection<DB>),
}

impl<DB: sqlx::Database> Deref for Held<DB> {
    type Target = DB::Connection;

    /// The connection either way.
    fn deref(&self) -> &DB::Connection {
        match self {
            Self::Tx(t) => t,
            Self::Plain(c) => c,
        }
    }
}

impl<DB: sqlx::Database> DerefMut for Held<DB> {
    /// The connection either way.
    fn deref_mut(&mut self) -> &mut DB::Connection {
        match self {
            Self::Tx(t) => t,
            Self::Plain(c) => c,
        }
    }
}

impl<DB: sqlx::Database> Held<DB> {
    /// Commits the transaction, if any.
    ///
    /// # Errors
    /// The database refuses the commit.
    async fn commit(self) -> Result<(), sqlx::Error> {
        match self {
            Self::Tx(t) => t.commit().await,
            Self::Plain(_) => Ok(()),
        }
    }
}

/// The connection of a run.
enum Link {
    /// MySQL or MariaDB.
    Mysql(Held<MySql>),
    /// SQLite.
    Sqlite(Held<Sqlite>),
    /// SQL Server, inside `BEGIN TRANSACTION` when `tx`.
    Sqlserver {
        /// The connection.
        conn: Box<bb8::PooledConnection<'static, SqlServerManager>>,
        /// A transaction is open.
        tx: bool,
    },
    /// ClickHouse, which keeps each statement as it runs.
    Clickhouse(Box<clickhouse::Client>),
    /// Snowflake, which keeps each statement as it runs.
    Snowflake(Box<snowflake::Client>),
    /// BigQuery, which keeps each statement as it runs.
    Bigquery(Box<bigquery::Client>),
}

/// Runs everything on a connection of `db`: the script once, or the SQL
/// per record. A failure inside the transaction leaves the database as
/// it was.
///
/// # Errors
/// The database can't be reached or refuses a statement, a field that
/// doesn't bind, or a rejection without an error link.
pub(super) async fn run(c: &Checked, db: &Database, io: &mut NodeIo) -> Result<(), Diagnostic> {
    let mut link = open(db, c.transaction).await?;
    match run_all(c, &mut link, io).await {
        Ok(()) => commit(link).await,
        Err(e) => {
            rollback(link).await;
            Err(e)
        }
    }
}

/// Takes a connection from `db` and opens a transaction on it when `tx`.
///
/// # Errors
/// The database can't be reached or refuses the transaction.
async fn open(db: &Database, tx: bool) -> Result<Link, Diagnostic> {
    let fail = |e: &dyn std::fmt::Display| connect_failed(db, e);
    Ok(match &db.pool {
        Pool::Mysql(p) => Link::Mysql(if tx {
            Held::Tx(p.begin().await.map_err(|e| fail(&e))?)
        } else {
            Held::Plain(p.acquire().await.map_err(|e| fail(&e))?)
        }),
        Pool::Sqlite(p) => Link::Sqlite(if tx {
            Held::Tx(p.begin().await.map_err(|e| fail(&e))?)
        } else {
            Held::Plain(p.acquire().await.map_err(|e| fail(&e))?)
        }),
        Pool::Sqlserver(p) => {
            let mut conn = p.get_owned().await.map_err(|e| fail(&e))?;
            if tx {
                conn.simple_query("SET XACT_ABORT ON; BEGIN TRANSACTION")
                    .await
                    .map_err(|e| failed(&e, None))?
                    .into_results()
                    .await
                    .map_err(|e| failed(&e, None))?;
            }
            Link::Sqlserver {
                conn: Box::new(conn),
                tx,
            }
        }
        Pool::Clickhouse(c) => Link::Clickhouse(c.clone()),
        Pool::Snowflake(c) => Link::Snowflake(c.clone()),
        Pool::Bigquery(c) => Link::Bigquery(c.clone()),
        Pool::Postgres(_) => unreachable!("PostgreSQL runs through its own connection"),
    })
}

/// The work on `link`: the script once, or the SQL per record.
///
/// # Errors
/// As [`run`].
async fn run_all(c: &Checked, link: &mut Link, io: &mut NodeIo) -> Result<(), Diagnostic> {
    if !c.each_record {
        exec(link, &c.sql, None).await?;
        while let Some(batch) = io.input.recv().await {
            if !io.output.send(batch).await {
                break;
            }
        }
        return Ok(());
    }
    if c.params.is_empty() {
        while let Some(batch) = io.input.recv().await {
            for row in 0..batch.num_rows() {
                exec(link, &c.sql, Some(row)).await?;
            }
            if !io.output.send(batch).await {
                break;
            }
        }
        return Ok(());
    }
    count_params(c, link).await?;
    let (table, picks) = params(c);
    let mut plans: PlanCache<Plan> = PlanCache::default();
    while let Some(batch) = io.input.recv().await {
        let plan = plans.get(batch.schema_ref(), |schema| {
            Plan::with_types(&picks, &table, "the SQL", schema, &own_type)
        })?;
        if !bound(c, link, plan, io, &batch).await? {
            break;
        }
    }
    Ok(())
}

/// The params as plan columns (`$1`, `$2`, ...) and picks bound to them.
fn params(c: &Checked) -> (Vec<TableColumn>, Vec<Pick>) {
    c.params
        .iter()
        .enumerate()
        .map(|(i, p)| {
            let name = format!("${}", i + 1);
            let column = TableColumn {
                name: name.clone(),
                type_name: String::new(),
            };
            let pick = Pick {
                field: p.name.clone(),
                column: name,
                at: Some(KeyPath::root().key("params").index(i)),
                key: false,
            };
            (column, pick)
        })
        .unzip()
}

/// A parameter takes the type of the field bound to it.
fn own_type(_: &TableColumn, field: &Field) -> Option<(ValueType, Target)> {
    types::value_type(field).map(|t| (t, Target::Same))
}

/// Checks that the SQL has as many parameters as `params` lists, before
/// any record runs. MySQL and SQLite count them when preparing; SQL Server
/// through `sp_describe_undeclared_parameters`, which can't describe every
/// statement (one using a temporary table made earlier in the run, say):
/// the count is then left to the first record.
///
/// # Errors
/// The database refuses the statement, or another count.
async fn count_params(c: &Checked, link: &mut Link) -> Result<(), Diagnostic> {
    let sql = AssertSqlSafe(c.sql.clone()).into_sql_str();
    let n = match link {
        Link::Mysql(h) => h.prepare(sql).await.map(|s| count(s.parameters())),
        Link::Sqlite(h) => h.prepare(sql).await.map(|s| count(s.parameters())),
        Link::Sqlserver { conn, .. } => Ok(undeclared(conn, &c.sql).await),
        Link::Clickhouse(_) => Ok(clickhouse_params(&c.sql)),
        Link::Snowflake(_) => Ok(question_params(&SnowflakeDialect {}, &c.sql)),
        Link::Bigquery(_) => Ok(question_params(&BigQueryDialect {}, &c.sql)),
    }
    .map_err(|e| failed(&e, None))?;
    let Some(n) = n else {
        return Ok(());
    };
    if n == c.params.len() {
        return Ok(());
    }
    Err(Diagnostic::error(format!(
        "The SQL has {n} parameter(s) but \"params\" lists {} field(s).",
        c.params.len()
    ))
    .at_path(KeyPath::root().key("params")))
}

/// The number of parameters SQL Server finds in `sql`, or `None` when it
/// can't tell.
async fn undeclared(
    conn: &mut bb8::PooledConnection<'static, SqlServerManager>,
    sql: &str,
) -> Option<usize> {
    let mut q = tiberius::Query::new("EXEC sp_describe_undeclared_parameters @tsql = @P1");
    q.bind(sql);
    let stream = q.query(&mut **conn).await.ok()?;
    let rows = stream.into_first_result().await.ok()?;
    Some(rows.len())
}

/// The number of ClickHouse parameters (`{p1:Type}`...) of `sql`: the
/// highest number used, or `None` when it uses other names, which the
/// server checks when it runs.
pub(super) fn clickhouse_params(sql: &str) -> Option<usize> {
    let mut highest = 0;
    let mut rest = sql;
    while let Some(i) = rest.find('{') {
        rest = &rest[i + 1..];
        let Some((name, _)) = rest.split_once(':') else {
            break;
        };
        let name = name.trim();
        if name.is_empty() || name.contains(['{', '}', '\'', '\n']) {
            continue;
        }
        let n = name.strip_prefix('p')?.parse::<usize>().ok()?;
        highest = highest.max(n);
    }
    Some(highest)
}

/// The number of `?` parameters of `sql` (Snowflake or BigQuery, as
/// `dialect` reads it), or `None` when it can't be read (the server then
/// checks when it runs).
pub(super) fn question_params(dialect: &dyn SqlDialect, sql: &str) -> Option<usize> {
    let tokens = Tokenizer::new(dialect, sql).tokenize().ok()?;
    Some(
        tokens
            .iter()
            .filter(|t| matches!(t, Token::Placeholder(p) if p == "?"))
            .count(),
    )
}

/// The number of parameters a statement says it has, if it says.
fn count<T>(params: Option<sqlx::Either<&[T], usize>>) -> Option<usize> {
    match params? {
        sqlx::Either::Left(types) => Some(types.len()),
        sqlx::Either::Right(n) => Some(n),
    }
}

/// Runs the SQL for every record of `batch` that binds, rejects the
/// others, and sends the bound records on.
///
/// # Errors
/// As [`run`].
async fn bound(
    c: &Checked,
    link: &mut Link,
    plan: &Plan,
    io: &mut NodeIo,
    batch: &RecordBatch,
) -> Result<bool, Diagnostic> {
    let converted = plan.apply(batch)?;
    io.output.reject(batch, &converted.rejected).await?;
    let cols = Cols::new(&converted.out)?;
    for row in 0..converted.out.num_rows() {
        let at = Some(row);
        match link {
            Link::Mysql(h) => {
                let mut args = sqlx::mysql::MySqlArguments::default();
                for col in &cols.0 {
                    add_mysql(&mut args, col, row).map_err(|e| failed(&e, at))?;
                }
                sqlx::query_with(AssertSqlSafe(c.sql.as_str()), args)
                    .execute(&mut **h)
                    .await
                    .map_err(|e| failed(&e, at))?;
            }
            Link::Sqlite(h) => {
                let mut args = sqlx::sqlite::SqliteArguments::default();
                for col in &cols.0 {
                    add_sqlite(&mut args, col, row).map_err(|e| failed(&e, at))?;
                }
                sqlx::query_with(AssertSqlSafe(c.sql.as_str()), args)
                    .execute(&mut **h)
                    .await
                    .map_err(|e| failed(&e, at))?;
            }
            Link::Sqlserver { conn, .. } => {
                let mut q = tiberius::Query::new(c.sql.as_str());
                for col in &cols.0 {
                    bind_sqlserver(&mut q, col, row);
                }
                q.execute(&mut ***conn).await.map_err(|e| failed(&e, at))?;
            }
            Link::Clickhouse(client) => {
                let values = cols
                    .0
                    .iter()
                    .map(|col| col.text(row))
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(|e| failed(&e, at))?;
                let mut cursor = query(client, &c.sql, &values)
                    .fetch_bytes("Null")
                    .map_err(|e| failed(&e, at))?;
                while cursor.next().await.map_err(|e| failed(&e, at))?.is_some() {}
            }
            Link::Snowflake(client) => {
                let values = cols
                    .0
                    .iter()
                    .map(|col| col.snowflake_text(row))
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(|e| failed(&e, at))?;
                client
                    .run(&c.sql, &values)
                    .await
                    .map_err(|e| failed(&e, at))?;
            }
            Link::Bigquery(client) => {
                let values = cols
                    .0
                    .iter()
                    .map(|col| col.snowflake_text(row))
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(|e| failed(&e, at))?;
                client
                    .run(&c.sql, &values)
                    .await
                    .map_err(|e| failed(&e, at))?;
            }
        }
    }
    if converted.passed.num_rows() == 0 {
        return Ok(true);
    }
    Ok(io.output.send(converted.passed).await)
}

/// Runs `sql` (any number of statements) on `link`; `row` is the record
/// it runs for, if any, for the message.
///
/// # Errors
/// The database refusing a statement.
async fn exec(link: &mut Link, sql: &str, row: Option<usize>) -> Result<(), Diagnostic> {
    match link {
        Link::Mysql(h) => sqlx::raw_sql(AssertSqlSafe(sql.to_owned()))
            .execute(&mut **h)
            .await
            .map(drop)
            .map_err(|e| failed(&e, row)),
        Link::Sqlite(h) => sqlx::raw_sql(AssertSqlSafe(sql.to_owned()))
            .execute(&mut **h)
            .await
            .map(drop)
            .map_err(|e| failed(&e, row)),
        Link::Sqlserver { conn, .. } => {
            conn.simple_query(sql)
                .await
                .map_err(|e| failed(&e, row))?
                .into_results()
                .await
                .map_err(|e| failed(&e, row))?;
            Ok(())
        }
        Link::Clickhouse(client) => {
            for statement in split(&ClickHouseDialect {}, sql) {
                execute(client, statement)
                    .await
                    .map_err(|e| failed(&e, row))?;
            }
            Ok(())
        }
        Link::Snowflake(client) => {
            for statement in split(&SnowflakeDialect {}, sql) {
                snowflake::execute(client, statement)
                    .await
                    .map_err(|e| failed(&e, row))?;
            }
            Ok(())
        }
        Link::Bigquery(client) => {
            for statement in split(&BigQueryDialect {}, sql) {
                bigquery::execute(client, statement)
                    .await
                    .map_err(|e| failed(&e, row))?;
            }
            Ok(())
        }
    }
}

/// Commits the transaction of `link`, if any.
///
/// # Errors
/// The database refuses the commit; nothing is kept then.
async fn commit(link: Link) -> Result<(), Diagnostic> {
    match link {
        Link::Mysql(h) => h.commit().await.map_err(|e| failed(&e, None)),
        Link::Sqlite(h) => h.commit().await.map_err(|e| failed(&e, None)),
        Link::Sqlserver { mut conn, tx } => {
            if tx {
                exec_sqlserver(&mut conn, "COMMIT TRANSACTION").await?;
            }
            Ok(())
        }
        Link::Clickhouse(_) | Link::Snowflake(_) | Link::Bigquery(_) => Ok(()),
    }
}

/// Undoes the transaction of `link`, if any. sqlx transactions roll back
/// when dropped; SQL Server needs the statement before its connection
/// goes back to the pool.
async fn rollback(link: Link) {
    if let Link::Sqlserver { mut conn, tx: true } = link {
        let _ = exec_sqlserver(&mut conn, "IF @@TRANCOUNT > 0 ROLLBACK TRANSACTION").await;
    }
}

/// Runs `sql` on a SQL Server connection.
///
/// # Errors
/// The database refusing it.
async fn exec_sqlserver(
    conn: &mut bb8::PooledConnection<'static, SqlServerManager>,
    sql: &str,
) -> Result<(), Diagnostic> {
    conn.simple_query(sql)
        .await
        .map_err(|e| failed(&e, None))?
        .into_results()
        .await
        .map_err(|e| failed(&e, None))?;
    Ok(())
}
