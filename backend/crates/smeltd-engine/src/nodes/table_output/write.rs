//! Running `table_output`: one transaction, an optional truncate, and one
//! binary bulk copy fed batch by batch.

use bytes::BytesMut;
use smeltd_core::Diagnostic;
use sqlx::AssertSqlSafe;
use sqlx::Connection as _;
use sqlx::postgres::PgConnection;

use super::{Checked, FieldColumn};
use crate::nodes::postgres::close;
use crate::nodes::postgres::copy::{failed, table_columns};
use crate::nodes::postgres::feed::{Feed, Picks};
use crate::pipeline::{Node, NodeFuture, NodeIo};

/// Runnable `table_output`.
pub(super) struct Writer {
    /// Checked config.
    config: Checked,
    /// Fields to write.
    picks: Picks,
}

impl Writer {
    /// A writer for a checked config.
    pub(super) fn new(config: Checked) -> Self {
        let picks = Picks {
            listed: config
                .fields
                .as_deref()
                .map(|f| FieldColumn::picks(f, "fields", false))
                .unwrap_or_default(),
            rest: config.fields.is_none(),
        };
        Self { config, picks }
    }

    /// Failure of a statement on the table, pointed at `table`.
    fn failed(&self, what: &str, e: &sqlx::Error) -> Diagnostic {
        failed(&self.config.table, what, e)
    }

    /// Writes every incoming batch inside the open transaction on `conn`,
    /// sending written records on and rejected ones down the error link.
    /// The copy starts with the first record to write, so a run with
    /// nothing to write never touches the table (beyond `truncate`).
    ///
    /// # Errors
    /// A field or column that doesn't bind, a rejected record without an
    /// error link, or the database refusing the copy.
    async fn write_all(&self, conn: &mut PgConnection, io: &mut NodeIo) -> Result<(), Diagnostic> {
        let c = &self.config;
        if c.truncate {
            let sql = AssertSqlSafe(format!("TRUNCATE {}", c.table.sql));
            sqlx::raw_sql(sql)
                .execute(&mut *conn)
                .await
                .map_err(|e| self.failed("Emptying table", &e))?;
        }
        let columns = table_columns(conn, &c.table).await?;
        let mut feed = Feed::new(&self.picks, &c.table, columns);
        let mut buf = BytesMut::with_capacity(1 << 20);
        if feed.start(io, &mut buf).await? {
            feed.copy_into(conn, &c.table, io, &mut buf).await?;
        }
        Ok(())
    }
}

impl Node for Writer {
    /// Connects, writes every record in one transaction, commits, and
    /// closes the connection. Any failure leaves the table as it was.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let mut conn = self.config.server.connect().await?;
            let written = async {
                let mut tx = conn
                    .begin()
                    .await
                    .map_err(|e| self.failed("Writing to table", &e))?;
                self.write_all(&mut tx, &mut io).await?;
                tx.commit()
                    .await
                    .map_err(|e| self.failed("Writing to table", &e))
            }
            .await;
            close(conn).await;
            written
        })
    }
}
