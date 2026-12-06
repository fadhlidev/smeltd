//! Batched `REPLACE INTO` / `INSERT IGNORE INTO` execution for [`super::MysqlBulkLoader`].

use smeltd_core::{Diagnostic, KeyPath};

use super::Checked;
use crate::connections::{ConnectionRef, Database, Pool};
use crate::dialect::Dialect;
use crate::nodes::db_source::{connect_failed, not_read};
use crate::nodes::dw_sql::{DbConn, DbVal};
use crate::nodes::keys::find as find_field;
use crate::pipeline::{Node, NodeFuture, NodeIo};

/// Maximum bind parameters per statement (conservative limit safe for SQLite & MySQL).
const MAX_PARAMS: usize = 30_000;

/// Runnable `mysql_bulk_loader` for `replace` and `ignore` actions.
pub(super) struct Loader {
    /// Validated configuration.
    spec: Checked,
}

impl Loader {
    /// Creates a bulk loader for `spec`.
    pub(super) fn new(spec: Checked) -> Self {
        Self { spec }
    }
}

impl Node for Loader {
    /// Connects, executes batched `REPLACE` or `INSERT IGNORE` in a transaction, and passes batches on.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let db = match &self.spec.connection {
                ConnectionRef::Resolved(c) => Database::open(c)?,
                ConnectionRef::Named(name) => return Err(not_read(name)),
            };
            let fail = |e: &dyn std::fmt::Display| connect_failed(&db, e);
            let res = match &db.pool {
                Pool::Mysql(p) => {
                    let mut conn = p.acquire().await.map_err(|e| fail(&e))?;
                    run_on(&self.spec, DbConn::Mysql(&mut conn), &mut io).await
                }
                Pool::Sqlite(p) => {
                    let mut conn = p.acquire().await.map_err(|e| fail(&e))?;
                    run_on(&self.spec, DbConn::Sqlite(&mut conn), &mut io).await
                }
                Pool::Postgres(p) => {
                    let mut conn = p.acquire().await.map_err(|e| fail(&e))?;
                    run_on(&self.spec, DbConn::Pg(&mut conn), &mut io).await
                }
                _ => Err(Diagnostic::error(format!(
                    "mysql_bulk_loader does not support {} connections yet.",
                    db.label
                ))
                .at_path(KeyPath::root().key("connection"))),
            };
            db.close().await;
            res
        })
    }
}

/// Runs inside a single transaction on `conn`.
async fn run_on(spec: &Checked, mut conn: DbConn<'_>, io: &mut NodeIo) -> Result<(), Diagnostic> {
    conn.begin(true).await?;
    let res = run_batches(spec, &mut conn, io).await;
    match res {
        Ok(()) => conn.commit(true).await,
        Err(e) => {
            conn.rollback(true).await;
            Err(e)
        }
    }
}

/// Streams incoming batches as multi-row `REPLACE INTO` / `INSERT [OR] IGNORE INTO` statements.
async fn run_batches(
    spec: &Checked,
    conn: &mut DbConn<'_>,
    io: &mut NodeIo,
) -> Result<(), Diagnostic> {
    let table_sql = conn.quote_table(spec.schema.as_deref(), &spec.table);
    let verb = match (conn.dialect(), spec.replace) {
        (_, true) => "REPLACE INTO",
        (Dialect::Sqlite, false) => "INSERT OR IGNORE INTO",
        (Dialect::Postgres, false) => "INSERT INTO",
        (_, false) => "INSERT IGNORE INTO",
    };
    let pg_ignore_suffix = if conn.dialect() == Dialect::Postgres && !spec.replace {
        " ON CONFLICT DO NOTHING"
    } else {
        ""
    };

    while let Some(batch) = io.input.recv().await {
        if batch.num_rows() > 0 {
            let schema = batch.schema_ref();
            let (col_indices, col_names): (Vec<usize>, Vec<String>) = match &spec.fields {
                Some(fs) => {
                    let mut idxs = Vec::with_capacity(fs.len());
                    let mut names = Vec::with_capacity(fs.len());
                    for (i, f) in fs.iter().enumerate() {
                        idxs.push(find_field(
                            schema,
                            &f.name,
                            KeyPath::root().key("fields").index(i).key("name"),
                        )?);
                        names.push(conn.quote(f.column()));
                    }
                    (idxs, names)
                }
                None => (
                    (0..batch.num_columns()).collect(),
                    schema
                        .fields()
                        .iter()
                        .map(|f| conn.quote(f.name()))
                        .collect(),
                ),
            };
            let ncols = col_indices.len().max(1);
            let rows_per_stmt = spec.bulk_size.min(MAX_PARAMS / ncols).max(1);
            let cols_sql = col_names.join(", ");

            let mut start = 0usize;
            while start < batch.num_rows() {
                let end = (start + rows_per_stmt).min(batch.num_rows());
                let chunk_rows = end - start;
                let mut params = Vec::with_capacity(chunk_rows * ncols);
                let mut groups = Vec::with_capacity(chunk_rows);
                for row in start..end {
                    let mut phs = Vec::with_capacity(ncols);
                    for &ci in &col_indices {
                        params.push(DbVal::from_array(batch.column(ci), row)?);
                        phs.push(conn.placeholder(params.len()));
                    }
                    groups.push(format!("({})", phs.join(", ")));
                }
                let sql = format!(
                    "{verb} {table_sql} ({cols_sql}) VALUES {}{pg_ignore_suffix}",
                    groups.join(", ")
                );
                conn.execute(&sql, &params).await.map_err(|e| {
                    Diagnostic::error(format!("Bulk load into {table_sql} failed: {e}"))
                        .with_detail(sql)
                })?;
                start = end;
            }
        }
        if !io.output.send(batch).await {
            break;
        }
    }
    Ok(())
}
