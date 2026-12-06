//! Executing `call_db_procedure` on PostgreSQL and MySQL/MariaDB.

use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::{Field, Schema};
use smeltd_core::{Diagnostic, KeyPath, ValueType};
use sqlx::mysql::{MySqlArguments, MySqlConnection};
use sqlx::postgres::PgConnection;
use sqlx::{
    AssertSqlSafe, Column as _, Executor as _, Row as _, SqlSafeStr as _, Statement as _,
    TypeInfo as _,
};

use super::{ArgDirection, Checked};
use crate::connections::{Database, Pool};
use crate::dialect::Dialect;
use crate::nodes::database_join::join::combine;
use crate::nodes::db_source::{Source, connect_failed, not_read};
use crate::nodes::execute_sql_script::{Param, params};
use crate::nodes::plan_cache::PlanCache;
use crate::nodes::postgres::columns::Columns;
use crate::nodes::postgres::plan::{Pick, Plan, TableColumn, Target};
use crate::nodes::postgres::{close, quote};
use crate::nodes::sql_write::{Cols, add_mysql};
use crate::nodes::table_input::batch::{Batch, unreadable};
use crate::nodes::table_input::sqlx_read::{my_cell, my_kind};
use crate::pipeline::{BATCH_ROWS, Node, NodeFuture, NodeIo, Rejection};
use crate::types;

/// Runnable `call_db_procedure`.
pub(super) struct Caller {
    /// Checked config.
    config: Checked,
}

impl Caller {
    /// Creates a caller for a checked config.
    pub(super) fn new(config: Checked) -> Self {
        Self { config }
    }
}

impl Node for Caller {
    /// Connects, invokes the procedure for each record, and closes the connection.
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
        _ => Err(Diagnostic::error(format!(
            "call_db_procedure is not supported on {} connections.",
            db.label
        ))
        .with_detail("Only PostgreSQL and MySQL/MariaDB stored procedures are supported.")
        .at_path(KeyPath::root().key("connection"))),
    }
}

/// Builds the PostgreSQL invocation SQL and returns `(sql, input_params, output_names)`.
pub(super) fn pg_sql(c: &Checked) -> (String, Vec<Param>, Vec<String>) {
    let in_params: Vec<Param> = c
        .args
        .iter()
        .filter(|a| matches!(a.direction, ArgDirection::In | ArgDirection::Inout))
        .filter_map(|a| a.field.as_ref().map(|f| Param { name: f.clone() }))
        .collect();
    let placeholders: Vec<String> = (1..=in_params.len()).map(|i| format!("${i}")).collect();
    let call = format!("{}({})", c.proc_ref.sql, placeholders.join(", "));
    let out_names: Vec<String> = c
        .args
        .iter()
        .filter_map(|a| a.out_name().map(str::to_owned))
        .collect();
    if let Some(ref res) = c.result {
        (
            format!("SELECT {call} AS {}", quote(res)),
            in_params,
            vec![res.clone()],
        )
    } else if !out_names.is_empty() {
        (format!("SELECT * FROM {call}"), in_params, out_names)
    } else {
        (format!("CALL {call}"), in_params, Vec::new())
    }
}

/// Builds the MySQL `CALL` SQL and optional `SELECT` for OUT/INOUT variables.
pub(super) fn mysql_sql(c: &Checked) -> (String, Option<String>, Vec<Param>, Vec<String>) {
    let qual = match &c.schema {
        Some(s) => format!(
            "{}.{}",
            Dialect::Mysql.quote(s),
            Dialect::Mysql.quote(&c.procedure)
        ),
        None => Dialect::Mysql.quote(&c.procedure),
    };
    let mut call_args = Vec::with_capacity(c.args.len());
    let mut in_params = Vec::new();
    let mut out_select = Vec::new();
    let mut out_names = Vec::new();
    for (i, arg) in c.args.iter().enumerate() {
        match arg.direction {
            ArgDirection::In => {
                call_args.push("?".to_owned());
                if let Some(ref f) = arg.field {
                    in_params.push(Param { name: f.clone() });
                }
            }
            ArgDirection::Out | ArgDirection::Inout => {
                let var = format!("@_smeltd_out_{i}");
                call_args.push(var.clone());
                let name = arg.out_name().unwrap_or("out").to_owned();
                out_select.push(format!("{var} AS {}", Dialect::Mysql.quote(&name)));
                out_names.push(name);
            }
        }
    }
    let call = format!("CALL {qual}({})", call_args.join(", "));
    let fetch = (!out_select.is_empty()).then(|| format!("SELECT {}", out_select.join(", ")));
    (call, fetch, in_params, out_names)
}

/// Renames `batch` columns to `names` (when lengths match) so OUT columns
/// take the configured field names.
fn rename_columns(batch: RecordBatch, names: &[String]) -> Result<RecordBatch, Diagnostic> {
    if names.is_empty() || batch.num_columns() != names.len() {
        return Ok(batch);
    }
    let fields: Vec<Field> = batch
        .schema()
        .fields()
        .iter()
        .zip(names)
        .map(|(f, n)| f.as_ref().clone().with_name(n))
        .collect();
    let cols: Vec<ArrayRef> = batch.columns().to_vec();
    RecordBatch::try_new(Arc::new(Schema::new(fields)), cols).map_err(|e| {
        Diagnostic::error("Procedure output could not be named.").with_detail(e.to_string())
    })
}

/// Runs `call_db_procedure` on PostgreSQL.
async fn run_pg(c: &Checked, conn: &mut PgConnection, io: &mut NodeIo) -> Result<(), Diagnostic> {
    let (sql, in_params, out_names) = pg_sql(c);
    let stmt = (&mut *conn)
        .prepare(AssertSqlSafe(sql).into_sql_str())
        .await
        .map_err(proc_failed)?;
    let p = params::columns(&stmt, &in_params)?;
    let has_outputs = !out_names.is_empty();
    let mut cols = if has_outputs {
        Some(Columns::new(
            stmt.columns(),
            &KeyPath::root().key("procedure"),
        )?)
    } else {
        None
    };
    let mut plans: PlanCache<Plan> = PlanCache::default();
    let mut picks: Vec<u32> = Vec::with_capacity(BATCH_ROWS);
    let mut db_errors: Vec<Rejection> = Vec::new();
    let _auto = c.auto_commit;

    while let Some(batch) = io.input.recv().await {
        let (passed, out_params) = if in_params.is_empty() {
            (batch, None)
        } else {
            let plan = plans.get(batch.schema_ref(), |schema| {
                Plan::new(&p.picks, &p.table, "the procedure", schema)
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
            if let Some(ref mut cols) = cols {
                match q.fetch_optional(&mut *conn).await {
                    Ok(Some(row)) => {
                        cols.push(&row, (row_idx + 1) as u64)?;
                        picks.push(row_idx as u32);
                    }
                    Ok(None) => {
                        cols.push_nulls();
                        picks.push(row_idx as u32);
                    }
                    Err(e) => {
                        db_errors.push(Rejection::new(row_idx, "db_error", e.to_string()));
                    }
                }
            } else {
                match q.execute(&mut *conn).await {
                    Ok(_) => picks.push(row_idx as u32),
                    Err(e) => db_errors.push(Rejection::new(row_idx, "db_error", e.to_string())),
                }
            }
        }
        if !picks.is_empty() {
            let out = if let Some(ref mut cols) = cols {
                let right = rename_columns(cols.finish()?, &out_names)?;
                combine(&passed, &picks, right, None)?
            } else {
                let idx = arrow_array::UInt32Array::from(picks.clone());
                let taken: Vec<ArrayRef> = passed
                    .columns()
                    .iter()
                    .map(|col| arrow_select::take::take(col.as_ref(), &idx, None))
                    .collect::<Result<_, _>>()
                    .map_err(crate::nodes::file_read::arrow_problem)?;
                RecordBatch::try_new(passed.schema(), taken)
                    .map_err(crate::nodes::file_read::arrow_problem)?
            };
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

/// Runs `call_db_procedure` on MySQL or MariaDB.
async fn run_mysql(
    c: &Checked,
    conn: &mut MySqlConnection,
    io: &mut NodeIo,
) -> Result<(), Diagnostic> {
    if c.result.is_some() {
        return Err(Diagnostic::error(
            "\"result\" is only supported on PostgreSQL functions; use an \"out\" argument on MySQL/MariaDB.",
        )
        .at_path(KeyPath::root().key("result")));
    }
    let (call_sql, fetch_sql, in_params, _out_names) = mysql_sql(c);
    let (table, param_picks): (Vec<TableColumn>, Vec<Pick>) = in_params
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
                    at: Some(KeyPath::root().key("args").index(i)),
                    key: false,
                },
            )
        })
        .unzip();
    let mut plans: PlanCache<Plan> = PlanCache::default();
    let mut picks: Vec<u32> = Vec::with_capacity(BATCH_ROWS);
    let mut db_errors: Vec<Rejection> = Vec::new();
    let mut buf = String::new();

    while let Some(batch) = io.input.recv().await {
        let (passed, out_params) = if in_params.is_empty() {
            (batch, None)
        } else {
            let plan = plans.get(batch.schema_ref(), |schema| {
                Plan::with_types(&param_picks, &table, "the procedure", schema, &own_type)
            })?;
            let converted = plan.apply(&batch)?;
            if !io.output.reject(&batch, &converted.rejected).await? {
                return Ok(());
            }
            (converted.passed, Some(converted.out))
        };
        let cols = out_params.as_ref().map(Cols::new).transpose()?;
        let mut out_batch: Option<(Vec<crate::nodes::table_input::sqlx_read::My>, Batch)> = None;
        picks.clear();
        db_errors.clear();
        for row_idx in 0..passed.num_rows() {
            let mut args = MySqlArguments::default();
            if let Some(ref cols) = cols {
                for col in &cols.0 {
                    add_mysql(&mut args, col, row_idx).map_err(bind_failed)?;
                }
            }
            if let Err(e) = sqlx::query_with(AssertSqlSafe(call_sql.as_str()), args)
                .execute(&mut *conn)
                .await
            {
                db_errors.push(Rejection::new(row_idx, "db_error", e.to_string()));
                continue;
            }
            if let Some(ref fetch) = fetch_sql {
                let row = match sqlx::query(AssertSqlSafe(fetch.as_str()))
                    .fetch_one(&mut *conn)
                    .await
                {
                    Ok(r) => r,
                    Err(e) => {
                        db_errors.push(Rejection::new(row_idx, "db_error", e.to_string()));
                        continue;
                    }
                };
                if out_batch.is_none() {
                    let at = KeyPath::root().key("procedure");
                    let mut kinds = Vec::with_capacity(row.columns().len());
                    let mut spec = Vec::with_capacity(row.columns().len());
                    for col in row.columns() {
                        let tn = col.type_info().name();
                        let (kind, ty) =
                            my_kind(tn).ok_or_else(|| unreadable(col.name(), tn, &at))?;
                        kinds.push(kind);
                        spec.push((col.name().to_owned(), ty));
                    }
                    out_batch = Some((kinds, Batch::new(spec, &at)?));
                }
                let (kinds, b) = out_batch.as_mut().expect("set above");
                for (i, kind) in kinds.iter().enumerate() {
                    let v = row
                        .try_get_raw(i)
                        .map_err(|e| b.bad(i, (row_idx + 1) as u64, e.to_string()))?;
                    let cell = my_cell(*kind, v, &mut buf)
                        .map_err(|e| b.bad(i, (row_idx + 1) as u64, e))?;
                    b.push(i, (row_idx + 1) as u64, cell)?;
                }
                b.end_row();
            }
            picks.push(row_idx as u32);
        }
        if !picks.is_empty() {
            let out = if let Some((_, mut b)) = out_batch {
                combine(&passed, &picks, b.finish()?, None)?
            } else {
                let idx = arrow_array::UInt32Array::from(picks.clone());
                let taken: Vec<ArrayRef> = passed
                    .columns()
                    .iter()
                    .map(|col| arrow_select::take::take(col.as_ref(), &idx, None))
                    .collect::<Result<_, _>>()
                    .map_err(crate::nodes::file_read::arrow_problem)?;
                RecordBatch::try_new(passed.schema(), taken)
                    .map_err(crate::nodes::file_read::arrow_problem)?
            };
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

/// A parameter takes the type of the incoming field bound to it.
fn own_type(_: &TableColumn, field: &Field) -> Option<(ValueType, Target)> {
    types::value_type(field).map(|t| (t, Target::Same))
}

/// Diagnostic for a failing procedure preparation.
fn proc_failed(e: impl std::fmt::Display) -> Diagnostic {
    Diagnostic::error("The stored procedure call failed.")
        .with_detail(e.to_string())
        .at_path(KeyPath::root().key("procedure"))
}

/// Diagnostic for a parameter that could not be bound.
fn bind_failed(e: impl std::fmt::Display) -> Diagnostic {
    Diagnostic::error("A value could not be bound to the procedure.").with_detail(e.to_string())
}
