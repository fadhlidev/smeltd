//! Running `table_input`: connecting, running the query and sending its
//! rows on in batches as they arrive.

use futures_util::TryStreamExt as _;
use smeltd_core::{Diagnostic, KeyPath};
use sqlx::Statement as _;
use sqlx::postgres::PgConnection;
use sqlx::{AssertSqlSafe, Executor as _, SqlSafeStr as _};

use super::Checked;
use crate::nodes::postgres::close;
use crate::nodes::postgres::columns::Columns;
use crate::pipeline::{BATCH_ROWS, Node, NodeFuture, NodeIo};

/// Runnable `table_input`.
pub(super) struct Reader {
    /// Checked config.
    config: Checked,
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
        let failed = |e: sqlx::Error| {
            Diagnostic::error("The query failed.")
                .with_detail(e.to_string())
                .at_path(KeyPath::root().key("sql"))
        };
        // Prepared first, so the columns are known even when no row comes.
        let sql = AssertSqlSafe(self.config.sql.clone()).into_sql_str();
        let statement = (&mut *conn).prepare(sql).await.map_err(failed)?;
        let mut columns = Columns::new(statement.columns(), &KeyPath::root().key("sql"))?;
        let mut rows = statement.query().fetch(&mut *conn);
        let mut read = 0_u64;
        while let Some(row) = rows.try_next().await.map_err(failed)? {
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
}

impl Node for Reader {
    /// Connects, sends every row of the query, and closes the connection.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let mut conn = self.config.server.connect().await?;
            let sent = self.send_rows(&mut conn, &mut io).await;
            close(conn).await;
            sent
        })
    }
}
