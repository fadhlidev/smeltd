//! Executing [`super::ExecuteRecordSqlScript`] on PostgreSQL, MySQL/MariaDB, and SQLite.

use arrow_array::cast::AsArray;
use arrow_array::{Array as _, ArrayRef, RecordBatch, UInt32Array};
use arrow_schema::DataType;
use arrow_select::take::take;
use smeltd_core::{Diagnostic, KeyPath};
use sqlx::AssertSqlSafe;
use sqlx::mysql::MySqlConnection;
use sqlx::postgres::PgConnection;
use sqlx::sqlite::SqliteConnection;

use super::Checked;
use crate::connections::{Database, Pool};
use crate::nodes::db_source::{Source, connect_failed, not_read};
use crate::nodes::file_read::{self, arrow_problem};
use crate::nodes::keys::find as find_field;
use crate::nodes::postgres::close;
use crate::pipeline::{Node, NodeFuture, NodeIo, Rejection};

/// Runnable `execute_record_sql_script` node.
pub(super) struct Runner {
    /// Validated configuration.
    spec: Checked,
}

impl Runner {
    /// Creates a runner for `spec`.
    pub(super) fn new(spec: Checked) -> Self {
        Self { spec }
    }
}

/// Database connection wrapper supporting PostgreSQL, MySQL/MariaDB, and SQLite.
enum Conn<'c> {
    /// PostgreSQL connection.
    Pg(&'c mut PgConnection),
    /// MySQL / MariaDB connection.
    Mysql(&'c mut MySqlConnection),
    /// SQLite connection.
    Sqlite(&'c mut SqliteConnection),
}

impl Conn<'_> {
    /// Executes raw SQL text (one or more `;`-separated statements).
    async fn exec_raw(&mut self, sql: &str) -> Result<(), sqlx::Error> {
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
    async fn begin(&mut self, enabled: bool) -> Result<(), Diagnostic> {
        if !enabled {
            return Ok(());
        }
        self.exec_raw("BEGIN").await.map_err(|e| {
            Diagnostic::error("Could not start transaction.").with_detail(e.to_string())
        })
    }

    /// Commits the transaction when `enabled`.
    async fn commit(&mut self, enabled: bool) -> Result<(), Diagnostic> {
        if !enabled {
            return Ok(());
        }
        self.exec_raw("COMMIT").await.map_err(|e| {
            Diagnostic::error("Could not commit transaction.").with_detail(e.to_string())
        })
    }

    /// Rolls back the transaction when `enabled`, ignoring secondary errors.
    async fn rollback(&mut self, enabled: bool) {
        if enabled {
            let _ = self.exec_raw("ROLLBACK").await;
        }
    }
}

impl Node for Runner {
    /// Connects, runs SQL for every incoming record, and commits or rolls back.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            match &self.spec.source {
                Source::Login(server) => {
                    let mut conn = server.connect().await?;
                    let res = run_on(&self.spec, Conn::Pg(&mut conn), &mut io).await;
                    close(conn).await;
                    res
                }
                Source::Connection(c) => {
                    let db = Database::open(c)?;
                    let fail = |e: &dyn std::fmt::Display| connect_failed(&db, e);
                    let res = match &db.pool {
                        Pool::Postgres(p) => {
                            let mut conn = p.acquire().await.map_err(|e| fail(&e))?;
                            run_on(&self.spec, Conn::Pg(&mut conn), &mut io).await
                        }
                        Pool::Mysql(p) => {
                            let mut conn = p.acquire().await.map_err(|e| fail(&e))?;
                            run_on(&self.spec, Conn::Mysql(&mut conn), &mut io).await
                        }
                        Pool::Sqlite(p) => {
                            let mut conn = p.acquire().await.map_err(|e| fail(&e))?;
                            run_on(&self.spec, Conn::Sqlite(&mut conn), &mut io).await
                        }
                        _ => Err(Diagnostic::error(format!(
                            "execute_record_sql_script does not support {} connections yet.",
                            db.label
                        ))
                        .at_path(KeyPath::root().key("connection"))),
                    };
                    db.close().await;
                    res
                }
                Source::Named(name) => Err(not_read(name)),
            }
        })
    }
}

/// Runs the record loop over `conn`, managing the optional transaction.
async fn run_on(spec: &Checked, mut conn: Conn<'_>, io: &mut NodeIo) -> Result<(), Diagnostic> {
    conn.begin(spec.transaction).await?;
    let res = run_batches(spec, &mut conn, io).await;
    match res {
        Ok(()) => conn.commit(spec.transaction).await,
        Err(e) => {
            conn.rollback(spec.transaction).await;
            Err(e)
        }
    }
}

/// Processes every incoming batch on `conn`.
async fn run_batches(
    spec: &Checked,
    conn: &mut Conn<'_>,
    io: &mut NodeIo,
) -> Result<(), Diagnostic> {
    while let Some(batch) = io.input.recv().await {
        let col_idx = find_field(
            batch.schema_ref(),
            &spec.sql_field,
            KeyPath::root().key("sql_field"),
        )?;
        let col = batch.column(col_idx);
        if !matches!(
            col.data_type(),
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
        ) {
            return Err(
                Diagnostic::error(format!("Field \"{}\" must be text.", spec.sql_field))
                    .with_detail(format!("found {}", col.data_type()))
                    .at_path(KeyPath::root().key("sql_field")),
            );
        }

        let mut kept: Vec<u32> = Vec::with_capacity(batch.num_rows());
        let mut rejections: Vec<Rejection> = Vec::new();

        for row in 0..batch.num_rows() {
            let raw_text = text_at(col, row).map(str::trim).filter(|s| !s.is_empty());
            let Some(val) = raw_text else {
                rejections.push(
                    Rejection::new(
                        row,
                        "empty_sql",
                        format!("Field \"{}\" is null or empty.", spec.sql_field),
                    )
                    .on_field(&spec.sql_field),
                );
                continue;
            };

            let sql = if spec.read_from_file {
                match read_sql_file(val, spec, io).await {
                    Ok(s) if !s.trim().is_empty() => s,
                    Ok(_) => {
                        rejections.push(
                            Rejection::new(
                                row,
                                "empty_sql",
                                format!("SQL file \"{val}\" is empty."),
                            )
                            .on_field(&spec.sql_field),
                        );
                        continue;
                    }
                    Err(d) => {
                        rejections.push(
                            Rejection::new(row, "file_error", d.summary).on_field(&spec.sql_field),
                        );
                        continue;
                    }
                }
            } else {
                val.to_owned()
            };

            if let Err(e) = conn.exec_raw(&sql).await {
                return Err(
                    Diagnostic::error(format!("SQL failed on record {}: {e}", row + 1))
                        .with_detail(sql),
                );
            }
            kept.push(u32::try_from(row).expect("batch fits u32"));
        }

        if !rejections.is_empty() {
            io.output.reject(&batch, &rejections).await?;
        }
        if !kept.is_empty() {
            let out = if kept.len() == batch.num_rows() {
                batch
            } else {
                let idx = UInt32Array::from(kept);
                let cols: Vec<ArrayRef> = batch
                    .columns()
                    .iter()
                    .map(|c| take(c.as_ref(), &idx, None))
                    .collect::<Result<_, _>>()
                    .map_err(arrow_problem)?;
                RecordBatch::try_new(batch.schema(), cols).map_err(arrow_problem)?
            };
            if !io.output.send(out).await {
                break;
            }
        }
    }
    Ok(())
}

/// Reads a SQL script file referenced by a record.
async fn read_sql_file(path: &str, spec: &Checked, io: &NodeIo) -> Result<String, Diagnostic> {
    let place = io.vars.place(path, spec.storage.as_ref())?;
    let mut raw = file_read::open_raw(path, &place, file_read::CHUNK_BYTES).await?;
    let mut buf = Vec::new();
    while let Some(chunk) = raw.next().await? {
        buf.extend_from_slice(&chunk.to_bytes());
    }
    String::from_utf8(buf).map_err(|e| {
        Diagnostic::error(format!("SQL file \"{path}\" is not valid UTF-8."))
            .with_detail(e.to_string())
    })
}

/// Reads the text at `row` from a `Utf8`, `LargeUtf8`, or `Utf8View` column.
fn text_at(col: &ArrayRef, row: usize) -> Option<&str> {
    if col.is_null(row) {
        return None;
    }
    match col.data_type() {
        DataType::Utf8 => Some(col.as_string::<i32>().value(row)),
        DataType::LargeUtf8 => Some(col.as_string::<i64>().value(row)),
        DataType::Utf8View => Some(col.as_string_view().value(row)),
        _ => None,
    }
}
