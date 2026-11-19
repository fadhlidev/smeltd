//! Running `table_input`: connecting, running the query and sending its
//! rows on in batches as they arrive.

use futures_util::TryStreamExt as _;
use smeltd_core::{Diagnostic, KeyPath};
use sqlx::Statement as _;
use sqlx::postgres::PgConnection;
use sqlx::{AssertSqlSafe, Executor as _, SqlSafeStr as _};

use super::{Checked, Source, mssql, sqlx_read};
use crate::connections::{Database, Pool};
use crate::nodes::postgres::close;
use crate::nodes::postgres::columns::Columns;
use crate::pipeline::{BATCH_ROWS, Node, NodeFuture, NodeIo};

/// Runnable `table_input`.
pub(super) struct Reader {
    /// Checked config.
    config: Checked,
}

/// The `sql` key, where query problems point.
pub(super) fn sql_key() -> KeyPath {
    KeyPath::root().key("sql")
}

/// The problem for a query the database refused.
pub(super) fn query_failed(e: impl std::fmt::Display) -> Diagnostic {
    Diagnostic::error("The query failed.")
        .with_detail(e.to_string())
        .at_path(sql_key())
}

impl Reader {
    /// A reader for a checked config.
    pub(super) fn new(config: Checked) -> Self {
        Self { config }
    }

    /// Runs the query on `conn` and sends its rows. Stops early, without
    /// an error, once nothing downstream listens.
    ///
    /// # Errors
    /// The query fails, returns a column the node can't read, or a value
    /// that can't be read.
    async fn send_rows(&self, conn: &mut PgConnection, io: &mut NodeIo) -> Result<(), Diagnostic> {
        // Prepared first, so the columns are known even when no row comes.
        let sql = AssertSqlSafe(self.config.sql.clone()).into_sql_str();
        let statement = (&mut *conn).prepare(sql).await.map_err(query_failed)?;
        let mut columns = Columns::new(statement.columns(), &sql_key())?;
        let mut rows = statement.query().fetch(&mut *conn);
        let mut read = 0_u64;
        while let Some(row) = rows.try_next().await.map_err(query_failed)? {
            read += 1;
            columns.push(&row, read)?;
            if columns.len() == BATCH_ROWS && !io.output.send(columns.finish()?).await {
                return Ok(());
            }
        }
        if columns.len() > 0 {
            io.output.send(columns.finish()?).await;
        }
        Ok(())
    }

    /// Sends the rows of the query on `db`, by its driver.
    ///
    /// # Errors
    /// No connection, or see [`Reader::send_rows`].
    async fn send_from(&self, db: &Database, io: &mut NodeIo) -> Result<(), Diagnostic> {
        let sql = &self.config.sql;
        match &db.pool {
            Pool::Postgres(p) => {
                let mut conn = p.acquire().await.map_err(|e| connect_failed(db, e))?;
                self.send_rows(&mut conn, io).await
            }
            Pool::Mysql(p) => {
                let mut conn = p.acquire().await.map_err(|e| connect_failed(db, e))?;
                sqlx_read::mysql(&mut conn, sql, io).await
            }
            Pool::Sqlite(p) => {
                let mut conn = p.acquire().await.map_err(|e| connect_failed(db, e))?;
                sqlx_read::sqlite(&mut conn, sql, io).await
            }
            Pool::Sqlserver(p) => {
                let mut conn = p.get().await.map_err(|e| connect_failed(db, e))?;
                mssql::read(&mut conn, sql, io).await
            }
        }
    }
}

/// The problem for a database that can't be reached.
fn connect_failed(db: &Database, e: impl std::fmt::Display) -> Diagnostic {
    db.fail("Could not connect to the database", e)
}

impl Node for Reader {
    /// Connects, sends every row of the query, and closes the connection.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            match &self.config.source {
                Source::Login(server) => {
                    let mut conn = server.connect().await?;
                    let sent = self.send_rows(&mut conn, &mut io).await;
                    close(conn).await;
                    sent
                }
                Source::Connection(c) => {
                    let db = Database::open(c)?;
                    let sent = self.send_from(&db, &mut io).await;
                    db.close().await;
                    sent
                }
                Source::Named(name) => Err(Diagnostic::error(format!(
                    "connection \"{name}\" wasn't read: run the pipeline from its project."
                ))
                .at_path(KeyPath::root().key("connection"))),
            }
        })
    }
}
