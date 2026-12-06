//! Executing `database_join` against PostgreSQL, MySQL/MariaDB, or SQLite.

use arrow_schema::Field;
use smeltd_core::{Diagnostic, KeyPath, ValueType};
use sqlx::mysql::{MySqlArguments, MySqlConnection};
use sqlx::postgres::PgConnection;
use sqlx::sqlite::{SqliteArguments, SqliteConnection};
use sqlx::{
    AssertSqlSafe, Column as _, Executor as _, Row as _, SqlSafeStr as _, Statement as _,
    TypeInfo as _,
};

use super::Checked;
use super::join::{combine, output_schema};
use crate::connections::{Database, Pool};
use crate::nodes::db_source::{Source, connect_failed, not_read};
use crate::nodes::execute_sql_script::params;
use crate::nodes::plan_cache::PlanCache;
use crate::nodes::postgres::close;
use crate::nodes::postgres::columns::Columns;
use crate::nodes::postgres::plan::{Pick, Plan, TableColumn, Target};
use crate::nodes::sql_write::{Cols, add_mysql, add_sqlite};
use crate::nodes::table_input::batch::{Batch, unreadable};
use crate::nodes::table_input::sqlx_read::{lite_cell, lite_prepared, my_cell, my_kind};
use crate::pipeline::{BATCH_ROWS, Node, NodeFuture, NodeIo, Rejection};
use crate::types;

/// Runnable `database_join`.
pub(super) struct Joiner {
    /// Checked config.
    config: Checked,
}

impl Joiner {
    /// Creates a joiner for a checked config.
    pub(super) fn new(config: Checked) -> Self {
        Self { config }
    }
}

impl Node for Joiner {
    /// Connects, joins every incoming batch against the query, and closes the connection.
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
            "database_join does not support {} connections yet.",
            db.label
        ))
        .at_path(KeyPath::root().key("connection"))),
    }
}

/// Runs `database_join` on PostgreSQL with typed parameter binding.
async fn run_pg(c: &Checked, conn: &mut PgConnection, io: &mut NodeIo) -> Result<(), Diagnostic> {
    let sql = AssertSqlSafe(c.sql.clone()).into_sql_str();
    let stmt = (&mut *conn).prepare(sql).await.map_err(query_failed)?;
    let p = params::columns(&stmt, &c.params)?;
    let mut cols = Columns::new(stmt.columns(), &sql_key())?;
    let mut plans: PlanCache<Plan> = PlanCache::default();
    let mut picks: Vec<u32> = Vec::with_capacity(BATCH_ROWS);
    let mut db_errors: Vec<Rejection> = Vec::new();

    while let Some(batch) = io.input.recv().await {
        output_schema(batch.schema_ref(), cols.schema(), c.prefix.as_deref())?;
        let (passed, out_params) = if c.params.is_empty() {
            (batch, None)
        } else {
            let plan = plans.get(batch.schema_ref(), |schema| {
                Plan::new(&p.picks, &p.table, "the SQL", schema)
            })?;
            let converted = plan.apply(&batch)?;
            if !io.output.reject(&batch, &converted.rejected).await? {
                return Ok(());
            }
            (converted.passed, Some(converted.out))
        };
        picks.clear();
        db_errors.clear();
        for row_idx in 0..passed.num_rows() {
            let mut q = stmt.query();
            if let Some(ref out_params) = out_params {
                for (kind, col) in p.kinds.iter().zip(out_params.columns()) {
                    q = params::bind(q, *kind, col, row_idx)?;
                }
            }
            let rows = match q.fetch_all(&mut *conn).await {
                Ok(r) => r,
                Err(e) => {
                    db_errors.push(Rejection::new(row_idx, "db_error", e.to_string()));
                    continue;
                }
            };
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
                let out = combine(&passed, &picks, right, c.prefix.as_deref())?;
                picks.clear();
                if !io.output.send(out).await {
                    return Ok(());
                }
            }
        }
        if !picks.is_empty() {
            let right = cols.finish()?;
            let out = combine(&passed, &picks, right, c.prefix.as_deref())?;
            picks.clear();
            if !io.output.send(out).await {
                return Ok(());
            }
        }
        if !io.output.reject(&passed, &db_errors).await? {
            return Ok(());
        }
    }
    Ok(())
}

/// Runs `database_join` on MySQL or MariaDB.
async fn run_mysql(
    c: &Checked,
    conn: &mut MySqlConnection,
    io: &mut NodeIo,
) -> Result<(), Diagnostic> {
    let sql = AssertSqlSafe(c.sql.clone()).into_sql_str();
    let stmt = (&mut *conn).prepare(sql).await.map_err(query_failed)?;
    check_param_count(stmt.parameters(), c.params.len())?;
    let mut kinds = Vec::with_capacity(stmt.columns().len());
    let mut cols_spec = Vec::with_capacity(stmt.columns().len());
    for col in stmt.columns() {
        let type_name = col.type_info().name();
        let (kind, ty) =
            my_kind(type_name).ok_or_else(|| unreadable(col.name(), type_name, &sql_key()))?;
        kinds.push(kind);
        cols_spec.push((col.name().to_owned(), ty));
    }
    let mut out_right = Batch::new(cols_spec, &sql_key())?;
    let (table, param_picks) = param_plan(c);
    let mut plans: PlanCache<Plan> = PlanCache::default();
    let mut picks: Vec<u32> = Vec::with_capacity(BATCH_ROWS);
    let mut db_errors: Vec<Rejection> = Vec::new();
    let mut buf = String::new();

    while let Some(batch) = io.input.recv().await {
        output_schema(batch.schema_ref(), out_right.schema(), c.prefix.as_deref())?;
        let (passed, out_params) = if c.params.is_empty() {
            (batch, None)
        } else {
            let plan = plans.get(batch.schema_ref(), |schema| {
                Plan::with_types(&param_picks, &table, "the SQL", schema, &own_type)
            })?;
            let converted = plan.apply(&batch)?;
            if !io.output.reject(&batch, &converted.rejected).await? {
                return Ok(());
            }
            (converted.passed, Some(converted.out))
        };
        let cols = out_params.as_ref().map(Cols::new).transpose()?;
        picks.clear();
        db_errors.clear();
        for row_idx in 0..passed.num_rows() {
            let mut args = MySqlArguments::default();
            if let Some(ref cols) = cols {
                for col in &cols.0 {
                    add_mysql(&mut args, col, row_idx).map_err(bind_failed)?;
                }
            }
            let rows = match sqlx::query_with(AssertSqlSafe(c.sql.as_str()), args)
                .fetch_all(&mut *conn)
                .await
            {
                Ok(r) => r,
                Err(e) => {
                    db_errors.push(Rejection::new(row_idx, "db_error", e.to_string()));
                    continue;
                }
            };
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
                let out = combine(&passed, &picks, right, c.prefix.as_deref())?;
                picks.clear();
                if !io.output.send(out).await {
                    return Ok(());
                }
            }
        }
        if !picks.is_empty() {
            let right = out_right.finish()?;
            let out = combine(&passed, &picks, right, c.prefix.as_deref())?;
            picks.clear();
            if !io.output.send(out).await {
                return Ok(());
            }
        }
        if !io.output.reject(&passed, &db_errors).await? {
            return Ok(());
        }
    }
    Ok(())
}

/// Runs `database_join` on SQLite.
async fn run_sqlite(
    c: &Checked,
    conn: &mut SqliteConnection,
    io: &mut NodeIo,
) -> Result<(), Diagnostic> {
    let sql = AssertSqlSafe(c.sql.clone()).into_sql_str();
    let stmt = (&mut *conn).prepare(sql).await.map_err(query_failed)?;
    check_param_count(stmt.parameters(), c.params.len())?;
    let (kinds, mut out_right) = lite_prepared(stmt.columns(), &sql_key())?;
    let (table, param_picks) = param_plan(c);
    let mut plans: PlanCache<Plan> = PlanCache::default();
    let mut picks: Vec<u32> = Vec::with_capacity(BATCH_ROWS);
    let mut db_errors: Vec<Rejection> = Vec::new();
    let mut buf = String::new();

    while let Some(batch) = io.input.recv().await {
        output_schema(batch.schema_ref(), out_right.schema(), c.prefix.as_deref())?;
        let (passed, out_params) = if c.params.is_empty() {
            (batch, None)
        } else {
            let plan = plans.get(batch.schema_ref(), |schema| {
                Plan::with_types(&param_picks, &table, "the SQL", schema, &own_type)
            })?;
            let converted = plan.apply(&batch)?;
            if !io.output.reject(&batch, &converted.rejected).await? {
                return Ok(());
            }
            (converted.passed, Some(converted.out))
        };
        let cols = out_params.as_ref().map(Cols::new).transpose()?;
        picks.clear();
        db_errors.clear();
        for row_idx in 0..passed.num_rows() {
            let mut args = SqliteArguments::default();
            if let Some(ref cols) = cols {
                for col in &cols.0 {
                    add_sqlite(&mut args, col, row_idx).map_err(bind_failed)?;
                }
            }
            let rows = match sqlx::query_with(AssertSqlSafe(c.sql.as_str()), args)
                .fetch_all(&mut *conn)
                .await
            {
                Ok(r) => r,
                Err(e) => {
                    db_errors.push(Rejection::new(row_idx, "db_error", e.to_string()));
                    continue;
                }
            };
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
                let out = combine(&passed, &picks, right, c.prefix.as_deref())?;
                picks.clear();
                if !io.output.send(out).await {
                    return Ok(());
                }
            }
        }
        if !picks.is_empty() {
            let right = out_right.finish()?;
            let out = combine(&passed, &picks, right, c.prefix.as_deref())?;
            picks.clear();
            if !io.output.send(out).await {
                return Ok(());
            }
        }
        if !io.output.reject(&passed, &db_errors).await? {
            return Ok(());
        }
    }
    Ok(())
}

/// Checks that the prepared statement's parameter count matches `params.len()`.
fn check_param_count<T>(
    params: Option<sqlx::Either<&[T], usize>>,
    expected: usize,
) -> Result<(), Diagnostic> {
    let found = match params {
        Some(sqlx::Either::Left(t)) => t.len(),
        Some(sqlx::Either::Right(n)) => n,
        None => return Ok(()),
    };
    if found == expected {
        return Ok(());
    }
    Err(Diagnostic::error(format!(
        "The SQL has {found} parameter(s) but \"params\" lists {expected} field(s)."
    ))
    .at_path(KeyPath::root().key("params")))
}

/// Builds plan columns and picks for untyped drivers (MySQL, SQLite).
fn param_plan(c: &Checked) -> (Vec<TableColumn>, Vec<Pick>) {
    c.params
        .iter()
        .enumerate()
        .map(|(i, p)| {
            let name = format!("${}", i + 1);
            (
                TableColumn {
                    name: name.clone(),
                    type_name: String::new(),
                },
                Pick {
                    field: p.name.clone(),
                    column: name,
                    at: Some(KeyPath::root().key("params").index(i)),
                    key: false,
                },
            )
        })
        .unzip()
}

/// A parameter takes the type of the incoming field bound to it.
fn own_type(_: &TableColumn, field: &Field) -> Option<(ValueType, Target)> {
    types::value_type(field).map(|t| (t, Target::Same))
}

/// Config key where SQL errors point.
fn sql_key() -> KeyPath {
    KeyPath::root().key("sql")
}

/// Diagnostic for a query refused by the database.
fn query_failed(e: impl std::fmt::Display) -> Diagnostic {
    Diagnostic::error("The query failed.")
        .with_detail(e.to_string())
        .at_path(sql_key())
}

/// Diagnostic for a parameter that could not be bound.
fn bind_failed(e: impl std::fmt::Display) -> Diagnostic {
    Diagnostic::error("A value could not be bound to the SQL.").with_detail(e.to_string())
}
