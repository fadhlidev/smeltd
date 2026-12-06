//! Executing `dynamic_sql_record` against PostgreSQL, MySQL/MariaDB, or SQLite.

use arrow_array::{Array as _, RecordBatch, StringArray};
use arrow_schema::DataType;
use smeltd_core::{Diagnostic, KeyPath};
use sqlx::mysql::MySqlConnection;
use sqlx::postgres::PgConnection;
use sqlx::sqlite::SqliteConnection;
use sqlx::{
    AssertSqlSafe, Column as _, Executor as _, Row as _, SqlSafeStr as _, Statement as _,
    TypeInfo as _,
};

use super::Checked;
use crate::connections::{Database, Pool};
use crate::nodes::database_join::join::{combine, output_schema};
use crate::nodes::db_source::{Source, connect_failed, not_read};
use crate::nodes::keys::find;
use crate::nodes::postgres::close;
use crate::nodes::postgres::columns::Columns;
use crate::nodes::table_input::batch::{Batch, unreadable};
use crate::nodes::table_input::sqlx_read::{Lite, My, lite_cell, lite_prepared, my_cell, my_kind};
use crate::pipeline::{BATCH_ROWS, Node, NodeFuture, NodeIo, Rejection};

/// Runnable `dynamic_sql_record`.
pub(super) struct Runner {
    /// Checked config.
    config: Checked,
}

impl Runner {
    /// Creates a runner for a checked config.
    pub(super) fn new(config: Checked) -> Self {
        Self { config }
    }
}

impl Node for Runner {
    /// Connects, runs each record's SQL field, and closes the connection.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            match &self.config.source {
                Source::Login(server) => {
                    let mut conn = server.connect().await?;
                    let res = run_pg(&self.config, &mut conn, &mut io).await;
                    close(conn).await;
                    res
                }
                Source::Connection(c) => {
                    let db = Database::open(c)?;
                    let res = run_db(&self.config, &db, &mut io).await;
                    db.close().await;
                    res
                }
                Source::Named(name) => Err(not_read(name)),
            }
        })
    }
}

/// Dispatches execution by connection driver.
async fn run_db(c: &Checked, db: &Database, io: &mut NodeIo) -> Result<(), Diagnostic> {
    let fail = |e: &dyn std::fmt::Display| connect_failed(db, e);
    match &db.pool {
        Pool::Postgres(p) => {
            let mut conn = p.acquire().await.map_err(|e| fail(&e))?;
            run_pg(c, &mut conn, io).await
        }
        Pool::Mysql(p) => {
            let mut conn = p.acquire().await.map_err(|e| fail(&e))?;
            run_mysql(c, &mut conn, io).await
        }
        Pool::Sqlite(p) => {
            let mut conn = p.acquire().await.map_err(|e| fail(&e))?;
            run_sqlite(c, &mut conn, io).await
        }
        _ => Err(Diagnostic::error(format!(
            "dynamic_sql_record does not support {} connections yet.",
            db.label
        ))
        .at_path(KeyPath::root().key("connection"))),
    }
}

/// Extracts the `sql_field` string column from `batch`.
///
/// # Errors
/// Field missing or not a string (`Utf8`).
fn sql_column<'a>(batch: &'a RecordBatch, field: &str) -> Result<&'a StringArray, Diagnostic> {
    let at = KeyPath::root().key("sql_field");
    let idx = find(batch.schema_ref(), field, at.clone())?;
    let col = batch.column(idx);
    if col.data_type() != &DataType::Utf8 {
        return Err(Diagnostic::error(format!(
            "Field \"{field}\" must be text (string) to hold SQL, not {}.",
            col.data_type()
        ))
        .at_path(at));
    }
    Ok(col
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("checked Utf8"))
}

/// Checks whether two query result schemas have the same column names and types.
fn same_columns(a: &arrow_schema::Schema, b: &arrow_schema::Schema) -> bool {
    a.fields().len() == b.fields().len()
        && a.fields()
            .iter()
            .zip(b.fields())
            .all(|(x, y)| x.name() == y.name() && x.data_type() == y.data_type())
}

/// Runs `dynamic_sql_record` on PostgreSQL.
async fn run_pg(c: &Checked, conn: &mut PgConnection, io: &mut NodeIo) -> Result<(), Diagnostic> {
    let mut state: Option<Columns> = match &c.template_sql {
        Some(t) => {
            let stmt = (&mut *conn)
                .prepare(AssertSqlSafe(t.clone()).into_sql_str())
                .await
                .map_err(template_failed)?;
            Some(Columns::new(
                stmt.columns(),
                &KeyPath::root().key("template_sql"),
            )?)
        }
        None => None,
    };
    let mut picks: Vec<u32> = Vec::with_capacity(BATCH_ROWS);
    let mut rejections: Vec<Rejection> = Vec::new();

    while let Some(batch) = io.input.recv().await {
        let sqls = sql_column(&batch, &c.sql_field)?;
        picks.clear();
        rejections.clear();
        for row_idx in 0..batch.num_rows() {
            let sql = sqls
                .is_valid(row_idx)
                .then(|| sqls.value(row_idx).trim())
                .filter(|s| !s.is_empty());
            let Some(sql) = sql else {
                if c.outer
                    && let Some(cols) = state.as_mut()
                {
                    cols.push_nulls();
                    picks.push(row_idx as u32);
                } else {
                    rejections.push(
                        Rejection::new(row_idx, "bad_value", "The SQL field is empty.")
                            .on_field(&c.sql_field),
                    );
                }
                continue;
            };
            let stmt = match (&mut *conn)
                .prepare(AssertSqlSafe(sql.to_owned()).into_sql_str())
                .await
            {
                Ok(s) => s,
                Err(e) => {
                    rejections.push(
                        Rejection::new(row_idx, "db_error", e.to_string()).on_field(&c.sql_field),
                    );
                    continue;
                }
            };
            let candidate = Columns::new(stmt.columns(), &KeyPath::root().key("sql_field"))?;
            match &state {
                None => {
                    output_schema(batch.schema_ref(), candidate.schema(), c.prefix.as_deref())?;
                    state = Some(candidate);
                }
                Some(existing) if !same_columns(existing.schema(), candidate.schema()) => {
                    rejections.push(
                        Rejection::new(
                            row_idx,
                            "schema_mismatch",
                            "The query returned different columns than earlier records.",
                        )
                        .on_field(&c.sql_field),
                    );
                    continue;
                }
                Some(_) => {}
            }
            let rows = match stmt.query().fetch_all(&mut *conn).await {
                Ok(r) => r,
                Err(e) => {
                    rejections.push(
                        Rejection::new(row_idx, "db_error", e.to_string()).on_field(&c.sql_field),
                    );
                    continue;
                }
            };
            let cols = state.as_mut().expect("set above");
            let take_n = c.limit.map_or(rows.len(), |max| max.min(rows.len()));
            for (n, row) in rows.iter().take(take_n).enumerate() {
                cols.push(row, (n + 1) as u64)?;
                picks.push(row_idx as u32);
            }
            if take_n == 0 && c.outer {
                cols.push_nulls();
                picks.push(row_idx as u32);
            }
            if picks.len() >= BATCH_ROWS {
                let right = cols.finish()?;
                let out = combine(&batch, &picks, right, c.prefix.as_deref())?;
                picks.clear();
                if !io.output.send(out).await {
                    return Ok(());
                }
            }
        }
        if !picks.is_empty()
            && let Some(cols) = state.as_mut()
        {
            let right = cols.finish()?;
            let out = combine(&batch, &picks, right, c.prefix.as_deref())?;
            picks.clear();
            if !io.output.send(out).await {
                return Ok(());
            }
        }
        if !io.output.reject(&batch, &rejections).await? {
            return Ok(());
        }
    }
    Ok(())
}

/// Prepares a MySQL statement's column decoders and batch builder.
fn mysql_state(
    cols: &[sqlx::mysql::MySqlColumn],
    at: &KeyPath,
) -> Result<(Vec<My>, Batch), Diagnostic> {
    let mut kinds = Vec::with_capacity(cols.len());
    let mut spec = Vec::with_capacity(cols.len());
    for col in cols {
        let type_name = col.type_info().name();
        let (kind, ty) = my_kind(type_name).ok_or_else(|| unreadable(col.name(), type_name, at))?;
        kinds.push(kind);
        spec.push((col.name().to_owned(), ty));
    }
    Ok((kinds, Batch::new(spec, at)?))
}

/// Runs `dynamic_sql_record` on MySQL or MariaDB.
async fn run_mysql(
    c: &Checked,
    conn: &mut MySqlConnection,
    io: &mut NodeIo,
) -> Result<(), Diagnostic> {
    let mut state: Option<(Vec<My>, Batch)> = match &c.template_sql {
        Some(t) => {
            let stmt = (&mut *conn)
                .prepare(AssertSqlSafe(t.clone()).into_sql_str())
                .await
                .map_err(template_failed)?;
            Some(mysql_state(
                stmt.columns(),
                &KeyPath::root().key("template_sql"),
            )?)
        }
        None => None,
    };
    let mut picks: Vec<u32> = Vec::with_capacity(BATCH_ROWS);
    let mut rejections: Vec<Rejection> = Vec::new();
    let mut buf = String::new();

    while let Some(batch) = io.input.recv().await {
        let sqls = sql_column(&batch, &c.sql_field)?;
        picks.clear();
        rejections.clear();
        for row_idx in 0..batch.num_rows() {
            let sql = sqls
                .is_valid(row_idx)
                .then(|| sqls.value(row_idx).trim())
                .filter(|s| !s.is_empty());
            let Some(sql) = sql else {
                if c.outer
                    && let Some((_, out_right)) = state.as_mut()
                {
                    out_right.push_nulls();
                    picks.push(row_idx as u32);
                } else {
                    rejections.push(
                        Rejection::new(row_idx, "bad_value", "The SQL field is empty.")
                            .on_field(&c.sql_field),
                    );
                }
                continue;
            };
            let stmt = match (&mut *conn)
                .prepare(AssertSqlSafe(sql.to_owned()).into_sql_str())
                .await
            {
                Ok(s) => s,
                Err(e) => {
                    rejections.push(
                        Rejection::new(row_idx, "db_error", e.to_string()).on_field(&c.sql_field),
                    );
                    continue;
                }
            };
            let candidate = mysql_state(stmt.columns(), &KeyPath::root().key("sql_field"))?;
            match &state {
                None => {
                    output_schema(
                        batch.schema_ref(),
                        candidate.1.schema(),
                        c.prefix.as_deref(),
                    )?;
                    state = Some(candidate);
                }
                Some((_, existing)) if !same_columns(existing.schema(), candidate.1.schema()) => {
                    rejections.push(
                        Rejection::new(
                            row_idx,
                            "schema_mismatch",
                            "The query returned different columns than earlier records.",
                        )
                        .on_field(&c.sql_field),
                    );
                    continue;
                }
                Some(_) => {}
            }
            let rows = match stmt.query().fetch_all(&mut *conn).await {
                Ok(r) => r,
                Err(e) => {
                    rejections.push(
                        Rejection::new(row_idx, "db_error", e.to_string()).on_field(&c.sql_field),
                    );
                    continue;
                }
            };
            let (kinds, out_right) = state.as_mut().expect("set above");
            let take_n = c.limit.map_or(rows.len(), |max| max.min(rows.len()));
            for (n, row) in rows.iter().take(take_n).enumerate() {
                for (i, kind) in kinds.iter().enumerate() {
                    let v = row
                        .try_get_raw(i)
                        .map_err(|e| out_right.bad(i, (n + 1) as u64, e.to_string()))?;
                    let cell = my_cell(*kind, v, &mut buf)
                        .map_err(|e| out_right.bad(i, (n + 1) as u64, e))?;
                    out_right.push(i, (n + 1) as u64, cell)?;
                }
                out_right.end_row();
                picks.push(row_idx as u32);
            }
            if take_n == 0 && c.outer {
                out_right.push_nulls();
                picks.push(row_idx as u32);
            }
            if picks.len() >= BATCH_ROWS {
                let right = out_right.finish()?;
                let out = combine(&batch, &picks, right, c.prefix.as_deref())?;
                picks.clear();
                if !io.output.send(out).await {
                    return Ok(());
                }
            }
        }
        if !picks.is_empty()
            && let Some((_, out_right)) = state.as_mut()
        {
            let right = out_right.finish()?;
            let out = combine(&batch, &picks, right, c.prefix.as_deref())?;
            picks.clear();
            if !io.output.send(out).await {
                return Ok(());
            }
        }
        if !io.output.reject(&batch, &rejections).await? {
            return Ok(());
        }
    }
    Ok(())
}

/// Runs `dynamic_sql_record` on SQLite.
async fn run_sqlite(
    c: &Checked,
    conn: &mut SqliteConnection,
    io: &mut NodeIo,
) -> Result<(), Diagnostic> {
    let mut state: Option<(Vec<Lite>, Batch)> = match &c.template_sql {
        Some(t) => {
            let stmt = (&mut *conn)
                .prepare(AssertSqlSafe(t.clone()).into_sql_str())
                .await
                .map_err(template_failed)?;
            Some(lite_prepared(
                stmt.columns(),
                &KeyPath::root().key("template_sql"),
            )?)
        }
        None => None,
    };
    let mut picks: Vec<u32> = Vec::with_capacity(BATCH_ROWS);
    let mut rejections: Vec<Rejection> = Vec::new();
    let mut buf = String::new();

    while let Some(batch) = io.input.recv().await {
        let sqls = sql_column(&batch, &c.sql_field)?;
        picks.clear();
        rejections.clear();
        for row_idx in 0..batch.num_rows() {
            let sql = sqls
                .is_valid(row_idx)
                .then(|| sqls.value(row_idx).trim())
                .filter(|s| !s.is_empty());
            let Some(sql) = sql else {
                if c.outer
                    && let Some((_, out_right)) = state.as_mut()
                {
                    out_right.push_nulls();
                    picks.push(row_idx as u32);
                } else {
                    rejections.push(
                        Rejection::new(row_idx, "bad_value", "The SQL field is empty.")
                            .on_field(&c.sql_field),
                    );
                }
                continue;
            };
            let stmt = match (&mut *conn)
                .prepare(AssertSqlSafe(sql.to_owned()).into_sql_str())
                .await
            {
                Ok(s) => s,
                Err(e) => {
                    rejections.push(
                        Rejection::new(row_idx, "db_error", e.to_string()).on_field(&c.sql_field),
                    );
                    continue;
                }
            };
            let candidate = lite_prepared(stmt.columns(), &KeyPath::root().key("sql_field"))?;
            match &state {
                None => {
                    output_schema(
                        batch.schema_ref(),
                        candidate.1.schema(),
                        c.prefix.as_deref(),
                    )?;
                    state = Some(candidate);
                }
                Some((_, existing)) if !same_columns(existing.schema(), candidate.1.schema()) => {
                    rejections.push(
                        Rejection::new(
                            row_idx,
                            "schema_mismatch",
                            "The query returned different columns than earlier records.",
                        )
                        .on_field(&c.sql_field),
                    );
                    continue;
                }
                Some(_) => {}
            }
            let rows = match stmt.query().fetch_all(&mut *conn).await {
                Ok(r) => r,
                Err(e) => {
                    rejections.push(
                        Rejection::new(row_idx, "db_error", e.to_string()).on_field(&c.sql_field),
                    );
                    continue;
                }
            };
            let (kinds, out_right) = state.as_mut().expect("set above");
            let take_n = c.limit.map_or(rows.len(), |max| max.min(rows.len()));
            for (n, row) in rows.iter().take(take_n).enumerate() {
                for (i, kind) in kinds.iter().enumerate() {
                    let v = row
                        .try_get_raw(i)
                        .map_err(|e| out_right.bad(i, (n + 1) as u64, e.to_string()))?;
                    let cell = lite_cell(*kind, v, &mut buf)
                        .map_err(|e| out_right.bad(i, (n + 1) as u64, e))?;
                    out_right.push(i, (n + 1) as u64, cell)?;
                }
                out_right.end_row();
                picks.push(row_idx as u32);
            }
            if take_n == 0 && c.outer {
                out_right.push_nulls();
                picks.push(row_idx as u32);
            }
            if picks.len() >= BATCH_ROWS {
                let right = out_right.finish()?;
                let out = combine(&batch, &picks, right, c.prefix.as_deref())?;
                picks.clear();
                if !io.output.send(out).await {
                    return Ok(());
                }
            }
        }
        if !picks.is_empty()
            && let Some((_, out_right)) = state.as_mut()
        {
            let right = out_right.finish()?;
            let out = combine(&batch, &picks, right, c.prefix.as_deref())?;
            picks.clear();
            if !io.output.send(out).await {
                return Ok(());
            }
        }
        if !io.output.reject(&batch, &rejections).await? {
            return Ok(());
        }
    }
    Ok(())
}

/// Diagnostic for a failing `template_sql`.
fn template_failed(e: impl std::fmt::Display) -> Diagnostic {
    Diagnostic::error("The template SQL failed.")
        .with_detail(e.to_string())
        .at_path(KeyPath::root().key("template_sql"))
}
