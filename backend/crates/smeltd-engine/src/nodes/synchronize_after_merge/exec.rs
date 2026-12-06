//! Executing `synchronize_after_merge` on PostgreSQL, MySQL/MariaDB, and SQLite.

use std::fmt::Write as _;

use arrow_array::{Array as _, RecordBatch, StringArray, UInt32Array};
use arrow_schema::{DataType, Field, Schema};
use arrow_select::take::take;
use smeltd_core::{Diagnostic, KeyPath, ValueType};
use sqlx::mysql::{MySqlArguments, MySqlConnection};
use sqlx::postgres::PgConnection;
use sqlx::sqlite::{SqliteArguments, SqliteConnection};
use sqlx::{AssertSqlSafe, Executor as _, SqlSafeStr as _, Statement as _};

use super::Checked;
use crate::connections::{Database, Pool};
use crate::dialect::Dialect;
use crate::nodes::db_source::{Source, connect_failed, not_read};
use crate::nodes::execute_sql_script::{Param, params};
use crate::nodes::file_read::arrow_problem;
use crate::nodes::keys::find as find_field;
use crate::nodes::postgres::close;
use crate::nodes::postgres::plan::{Pick, Plan, TableColumn, Target};
use crate::nodes::sql_write::{Cols, add_mysql, add_sqlite};
use crate::pipeline::{Node, NodeFuture, NodeIo, Rejection};
use crate::types;

/// Runnable `synchronize_after_merge`.
pub(super) struct Synchronizer {
    /// Checked config.
    config: Checked,
}

impl Synchronizer {
    /// Creates a synchronizer for a checked config.
    pub(super) fn new(config: Checked) -> Self {
        Self { config }
    }
}

/// Operation resolved from `operation_field` for one row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Op {
    /// INSERT row.
    Insert,
    /// UPDATE row by keys.
    Update,
    /// DELETE row by keys.
    Delete,
    /// No-op; pass through unchanged.
    Ignore,
}

impl Node for Synchronizer {
    /// Connects, applies all incoming batches (in one transaction when configured), and closes.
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

/// Dispatches by database driver.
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
            "synchronize_after_merge does not support {} connections yet.",
            db.label
        ))
        .at_path(KeyPath::root().key("connection"))),
    }
}

/// Resolved `(field_name, column_name)` lists for keys and non-key values.
struct ColumnsPlan {
    /// Key `(field, column)` pairs.
    keys: Vec<(String, String)>,
    /// Value `(field, column)` pairs.
    values: Vec<(String, String)>,
}

impl ColumnsPlan {
    /// Resolves key and value column mappings against `schema`.
    fn for_schema(c: &Checked, schema: &Schema) -> Result<Self, Diagnostic> {
        let keys: Vec<(String, String)> = c
            .keys
            .iter()
            .enumerate()
            .map(|(i, k)| {
                find_field(
                    schema,
                    &k.name,
                    KeyPath::root().key("keys").index(i).key("name"),
                )?;
                Ok((k.name.clone(), k.column().to_owned()))
            })
            .collect::<Result<_, Diagnostic>>()?;
        let values: Vec<(String, String)> = match &c.fields {
            Some(list) => list
                .iter()
                .enumerate()
                .map(|(i, f)| {
                    find_field(
                        schema,
                        &f.name,
                        KeyPath::root().key("fields").index(i).key("name"),
                    )?;
                    Ok((f.name.clone(), f.column().to_owned()))
                })
                .collect::<Result<_, Diagnostic>>()?,
            None => schema
                .fields()
                .iter()
                .map(|f| f.name())
                .filter(|name| *name != &c.operation_field && !keys.iter().any(|(k, _)| k == *name))
                .map(|name| (name.clone(), name.clone()))
                .collect(),
        };
        Ok(Self { keys, values })
    }

    /// Generates `(insert_sql, update_sql, delete_sql)` for `dialect`.
    fn sql(&self, dialect: Dialect, table: &str) -> (String, Option<String>, String) {
        let ph = |n: usize| match dialect {
            Dialect::Postgres => format!("${n}"),
            _ => "?".to_owned(),
        };
        // INSERT: keys + values
        let all_cols: Vec<String> = self
            .keys
            .iter()
            .chain(&self.values)
            .map(|(_, c)| dialect.quote(c))
            .collect();
        let all_ph: Vec<String> = (1..=all_cols.len()).map(ph).collect();
        let insert_sql = format!(
            "INSERT INTO {table} ({}) VALUES ({})",
            all_cols.join(", "),
            all_ph.join(", ")
        );
        // UPDATE: SET values..., WHERE keys...
        let update_sql = (!self.values.is_empty()).then(|| {
            let mut s = format!("UPDATE {table} SET ");
            let mut n = 0usize;
            for (i, (_, c)) in self.values.iter().enumerate() {
                n += 1;
                if i > 0 {
                    s.push_str(", ");
                }
                let _ = write!(s, "{} = {}", dialect.quote(c), ph(n));
            }
            s.push_str(" WHERE ");
            for (i, (_, c)) in self.keys.iter().enumerate() {
                n += 1;
                if i > 0 {
                    s.push_str(" AND ");
                }
                let _ = write!(s, "{} = {}", dialect.quote(c), ph(n));
            }
            s
        });
        // DELETE: WHERE keys...
        let mut delete_sql = format!("DELETE FROM {table} WHERE ");
        for (i, (_, c)) in self.keys.iter().enumerate() {
            if i > 0 {
                delete_sql.push_str(" AND ");
            }
            let _ = write!(delete_sql, "{} = {}", dialect.quote(c), ph(i + 1));
        }
        (insert_sql, update_sql, delete_sql)
    }
}

/// Qualified table name for `dialect`.
fn qual_table(dialect: Dialect, c: &Checked) -> String {
    if dialect == Dialect::Postgres {
        return c.table.sql.clone();
    }
    match &c.schema {
        Some(s) => format!("{}.{}", dialect.quote(s), dialect.quote(&c.table_name)),
        None => dialect.quote(&c.table_name),
    }
}

/// Extracts `operation_field` as `StringArray`.
fn op_column<'a>(batch: &'a RecordBatch, field: &str) -> Result<&'a StringArray, Diagnostic> {
    let at = KeyPath::root().key("operation_field");
    let idx = find_field(batch.schema_ref(), field, at.clone())?;
    let col = batch.column(idx);
    if col.data_type() != &DataType::Utf8 {
        return Err(Diagnostic::error(format!(
            "Field \"{field}\" must be string, not {}.",
            col.data_type()
        ))
        .at_path(at));
    }
    Ok(col
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("checked Utf8"))
}

/// Parses one row's operation flag.
fn classify(c: &Checked, ops: &StringArray, row: usize) -> Result<Op, Rejection> {
    if !ops.is_valid(row) {
        return Err(
            Rejection::new(row, "bad_operation", "The operation field is empty.")
                .on_field(&c.operation_field),
        );
    }
    let val = ops.value(row);
    if val == c.insert_value {
        Ok(Op::Insert)
    } else if val == c.update_value {
        Ok(Op::Update)
    } else if val == c.delete_value {
        Ok(Op::Delete)
    } else if c.ignore_value.as_deref() == Some(val) {
        Ok(Op::Ignore)
    } else {
        Err(Rejection::new(
            row,
            "bad_operation",
            format!("Unknown operation flag \"{val}\"."),
        )
        .on_field(&c.operation_field))
    }
}

/// Checks whether any key column of `row` is null.
fn has_null_key(batch: &RecordBatch, key_indices: &[usize], row: usize) -> Option<String> {
    for &idx in key_indices {
        if !batch.column(idx).is_valid(row) {
            return Some(batch.schema().field(idx).name().clone());
        }
    }
    None
}

/// Takes `kept` rows of `batch` to pass downstream.
fn take_kept(batch: &RecordBatch, kept: &[u32]) -> Result<RecordBatch, Diagnostic> {
    if kept.len() == batch.num_rows() {
        return Ok(batch.clone());
    }
    let idx = UInt32Array::from(kept.to_vec());
    let cols = batch
        .columns()
        .iter()
        .map(|c| take(c.as_ref(), &idx, None))
        .collect::<Result<Vec<_>, _>>()
        .map_err(arrow_problem)?;
    RecordBatch::try_new(batch.schema(), cols).map_err(arrow_problem)
}

/// Builds untyped `Plan` for `fields` in order.
fn untyped_plan(names: &[String], schema: &arrow_schema::SchemaRef) -> Result<Plan, Diagnostic> {
    let (table, picks): (Vec<TableColumn>, Vec<Pick>) = names
        .iter()
        .enumerate()
        .map(|(i, name)| {
            let col = format!("${}", i + 1);
            (
                TableColumn {
                    name: col.clone(),
                    type_name: String::new(),
                },
                Pick {
                    field: name.clone(),
                    column: col,
                    at: None,
                    key: false,
                },
            )
        })
        .unzip();
    Plan::with_types(&picks, &table, "the table", schema, &own_type)
}

/// Own field type for untyped drivers.
fn own_type(_: &TableColumn, field: &Field) -> Option<(ValueType, Target)> {
    types::value_type(field).map(|t| (t, Target::Same))
}

/// Runs `synchronize_after_merge` on PostgreSQL.
async fn run_pg(c: &Checked, conn: &mut PgConnection, io: &mut NodeIo) -> Result<(), Diagnostic> {
    if c.transaction {
        sqlx::raw_sql("BEGIN")
            .execute(&mut *conn)
            .await
            .map_err(db_failed)?;
    }
    let res = run_pg_inner(c, conn, io).await;
    if c.transaction {
        match &res {
            Ok(()) => sqlx::raw_sql("COMMIT")
                .execute(&mut *conn)
                .await
                .map_err(db_failed)
                .map(drop)?,
            Err(_) => {
                let _ = sqlx::raw_sql("ROLLBACK").execute(&mut *conn).await;
            }
        }
    }
    res
}

/// Body of PostgreSQL execution.
async fn run_pg_inner(
    c: &Checked,
    conn: &mut PgConnection,
    io: &mut NodeIo,
) -> Result<(), Diagnostic> {
    let table_sql = qual_table(Dialect::Postgres, c);
    while let Some(batch) = io.input.recv().await {
        if batch.num_rows() == 0 {
            if !io.output.send(batch).await {
                break;
            }
            continue;
        }
        let ops = op_column(&batch, &c.operation_field)?;
        let cp = ColumnsPlan::for_schema(c, batch.schema_ref())?;
        let (ins_sql, upd_sql, del_sql) = cp.sql(Dialect::Postgres, &table_sql);
        let ins_stmt = (&mut *conn)
            .prepare(AssertSqlSafe(ins_sql).into_sql_str())
            .await
            .map_err(db_failed)?;
        let ins_names: Vec<Param> = cp
            .keys
            .iter()
            .chain(&cp.values)
            .map(|(f, _)| Param { name: f.clone() })
            .collect();
        let ins_p = params::columns(&ins_stmt, &ins_names)?;
        let ins_plan = Plan::new(&ins_p.picks, &ins_p.table, "the table", batch.schema_ref())?;
        let ins_conv = ins_plan.apply(&batch)?;

        let upd = match upd_sql {
            Some(sql) => {
                let stmt = (&mut *conn)
                    .prepare(AssertSqlSafe(sql).into_sql_str())
                    .await
                    .map_err(db_failed)?;
                let names: Vec<Param> = cp
                    .values
                    .iter()
                    .chain(&cp.keys)
                    .map(|(f, _)| Param { name: f.clone() })
                    .collect();
                let p = params::columns(&stmt, &names)?;
                let plan = Plan::new(&p.picks, &p.table, "the table", batch.schema_ref())?;
                Some((stmt, p, plan.apply(&batch)?))
            }
            None => None,
        };
        let del_stmt = (&mut *conn)
            .prepare(AssertSqlSafe(del_sql).into_sql_str())
            .await
            .map_err(db_failed)?;
        let del_names: Vec<Param> = cp
            .keys
            .iter()
            .map(|(f, _)| Param { name: f.clone() })
            .collect();
        let del_p = params::columns(&del_stmt, &del_names)?;
        let del_plan = Plan::new(&del_p.picks, &del_p.table, "the table", batch.schema_ref())?;
        let del_conv = del_plan.apply(&batch)?;

        let key_indices: Vec<usize> = cp
            .keys
            .iter()
            .map(|(f, _)| batch.schema().index_of(f).expect("checked"))
            .collect();

        // Map conversion rejections by row so we skip them cleanly.
        let mut conv_bad: Vec<Option<Rejection>> = vec![None; batch.num_rows()];
        for r in ins_conv.rejected.into_iter().chain(del_conv.rejected) {
            conv_bad[r.row].get_or_insert(r);
        }
        let mut kept = Vec::with_capacity(batch.num_rows());
        let mut rejections = Vec::new();
        let mut conv_pos = 0usize;

        for (row, bad) in conv_bad.into_iter().enumerate() {
            if let Some(rej) = bad {
                rejections.push(rej);
                continue;
            }
            let pos = conv_pos;
            conv_pos += 1;
            let op = match classify(c, ops, row) {
                Ok(o) => o,
                Err(rej) => {
                    rejections.push(rej);
                    continue;
                }
            };
            if matches!(op, Op::Update | Op::Delete)
                && let Some(kname) = has_null_key(&batch, &key_indices, row)
            {
                rejections.push(
                    Rejection::new(row, "null_key", format!("Key field \"{kname}\" is null."))
                        .on_field(&kname),
                );
                continue;
            }
            let exec_res = match op {
                Op::Ignore => Ok(()),
                Op::Insert => {
                    let mut q = ins_stmt.query();
                    for (kind, col) in ins_p.kinds.iter().zip(ins_conv.out.columns()) {
                        q = params::bind(q, *kind, col, pos)?;
                    }
                    q.execute(&mut *conn).await.map(drop)
                }
                Op::Update => match &upd {
                    Some((stmt, p, conv)) => {
                        let mut q = stmt.query();
                        for (kind, col) in p.kinds.iter().zip(conv.out.columns()) {
                            q = params::bind(q, *kind, col, pos)?;
                        }
                        q.execute(&mut *conn).await.map(drop)
                    }
                    None => Ok(()),
                },
                Op::Delete => {
                    let mut q = del_stmt.query();
                    for (kind, col) in del_p.kinds.iter().zip(del_conv.out.columns()) {
                        q = params::bind(q, *kind, col, pos)?;
                    }
                    q.execute(&mut *conn).await.map(drop)
                }
            };
            match exec_res {
                Ok(()) => kept.push(row as u32),
                Err(e) => rejections.push(Rejection::new(row, "db_error", e.to_string())),
            }
        }
        if !kept.is_empty() && !io.output.send(take_kept(&batch, &kept)?).await {
            return Ok(());
        }
        if !io.output.reject(&batch, &rejections).await? {
            return Ok(());
        }
    }
    Ok(())
}

/// Runs `synchronize_after_merge` on MySQL/MariaDB.
async fn run_mysql(
    c: &Checked,
    conn: &mut MySqlConnection,
    io: &mut NodeIo,
) -> Result<(), Diagnostic> {
    if c.transaction {
        sqlx::raw_sql("BEGIN")
            .execute(&mut *conn)
            .await
            .map_err(db_failed)?;
    }
    let res = run_mysql_inner(c, conn, io).await;
    if c.transaction {
        match &res {
            Ok(()) => sqlx::raw_sql("COMMIT")
                .execute(&mut *conn)
                .await
                .map_err(db_failed)
                .map(drop)?,
            Err(_) => {
                let _ = sqlx::raw_sql("ROLLBACK").execute(&mut *conn).await;
            }
        }
    }
    res
}

/// Body of MySQL execution.
async fn run_mysql_inner(
    c: &Checked,
    conn: &mut MySqlConnection,
    io: &mut NodeIo,
) -> Result<(), Diagnostic> {
    let table_sql = qual_table(Dialect::Mysql, c);
    while let Some(batch) = io.input.recv().await {
        if batch.num_rows() == 0 {
            if !io.output.send(batch).await {
                break;
            }
            continue;
        }
        let ops = op_column(&batch, &c.operation_field)?;
        let cp = ColumnsPlan::for_schema(c, batch.schema_ref())?;
        let (ins_sql, upd_sql, del_sql) = cp.sql(Dialect::Mysql, &table_sql);
        let ins_names: Vec<String> = cp
            .keys
            .iter()
            .chain(&cp.values)
            .map(|(f, _)| f.clone())
            .collect();
        let upd_names: Vec<String> = cp
            .values
            .iter()
            .chain(&cp.keys)
            .map(|(f, _)| f.clone())
            .collect();
        let del_names: Vec<String> = cp.keys.iter().map(|(f, _)| f.clone()).collect();
        let ins_out = untyped_plan(&ins_names, batch.schema_ref())?
            .apply(&batch)?
            .out;
        let upd_out = untyped_plan(&upd_names, batch.schema_ref())?
            .apply(&batch)?
            .out;
        let del_out = untyped_plan(&del_names, batch.schema_ref())?
            .apply(&batch)?
            .out;
        let ins_cols = Cols::new(&ins_out)?;
        let upd_cols = Cols::new(&upd_out)?;
        let del_cols = Cols::new(&del_out)?;
        let key_indices: Vec<usize> = cp
            .keys
            .iter()
            .map(|(f, _)| batch.schema().index_of(f).expect("checked"))
            .collect();

        let mut kept = Vec::with_capacity(batch.num_rows());
        let mut rejections = Vec::new();
        for row in 0..batch.num_rows() {
            let op = match classify(c, ops, row) {
                Ok(o) => o,
                Err(rej) => {
                    rejections.push(rej);
                    continue;
                }
            };
            if matches!(op, Op::Update | Op::Delete)
                && let Some(kname) = has_null_key(&batch, &key_indices, row)
            {
                rejections.push(
                    Rejection::new(row, "null_key", format!("Key field \"{kname}\" is null."))
                        .on_field(&kname),
                );
                continue;
            }
            let exec_res = match op {
                Op::Ignore => Ok(()),
                Op::Insert => {
                    let mut args = MySqlArguments::default();
                    for col in &ins_cols.0 {
                        add_mysql(&mut args, col, row).map_err(bind_failed)?;
                    }
                    sqlx::query_with(AssertSqlSafe(ins_sql.as_str()), args)
                        .execute(&mut *conn)
                        .await
                        .map(drop)
                }
                Op::Update => match &upd_sql {
                    Some(sql) => {
                        let mut args = MySqlArguments::default();
                        for col in &upd_cols.0 {
                            add_mysql(&mut args, col, row).map_err(bind_failed)?;
                        }
                        sqlx::query_with(AssertSqlSafe(sql.as_str()), args)
                            .execute(&mut *conn)
                            .await
                            .map(drop)
                    }
                    None => Ok(()),
                },
                Op::Delete => {
                    let mut args = MySqlArguments::default();
                    for col in &del_cols.0 {
                        add_mysql(&mut args, col, row).map_err(bind_failed)?;
                    }
                    sqlx::query_with(AssertSqlSafe(del_sql.as_str()), args)
                        .execute(&mut *conn)
                        .await
                        .map(drop)
                }
            };
            match exec_res {
                Ok(()) => kept.push(row as u32),
                Err(e) => rejections.push(Rejection::new(row, "db_error", e.to_string())),
            }
        }
        if !kept.is_empty() && !io.output.send(take_kept(&batch, &kept)?).await {
            return Ok(());
        }
        if !io.output.reject(&batch, &rejections).await? {
            return Ok(());
        }
    }
    Ok(())
}

/// Runs `synchronize_after_merge` on SQLite.
async fn run_sqlite(
    c: &Checked,
    conn: &mut SqliteConnection,
    io: &mut NodeIo,
) -> Result<(), Diagnostic> {
    if c.transaction {
        sqlx::raw_sql("BEGIN")
            .execute(&mut *conn)
            .await
            .map_err(db_failed)?;
    }
    let res = run_sqlite_inner(c, conn, io).await;
    if c.transaction {
        match &res {
            Ok(()) => sqlx::raw_sql("COMMIT")
                .execute(&mut *conn)
                .await
                .map_err(db_failed)
                .map(drop)?,
            Err(_) => {
                let _ = sqlx::raw_sql("ROLLBACK").execute(&mut *conn).await;
            }
        }
    }
    res
}

/// Body of SQLite execution.
async fn run_sqlite_inner(
    c: &Checked,
    conn: &mut SqliteConnection,
    io: &mut NodeIo,
) -> Result<(), Diagnostic> {
    let table_sql = qual_table(Dialect::Sqlite, c);
    while let Some(batch) = io.input.recv().await {
        if batch.num_rows() == 0 {
            if !io.output.send(batch).await {
                break;
            }
            continue;
        }
        let ops = op_column(&batch, &c.operation_field)?;
        let cp = ColumnsPlan::for_schema(c, batch.schema_ref())?;
        let (ins_sql, upd_sql, del_sql) = cp.sql(Dialect::Sqlite, &table_sql);
        let ins_names: Vec<String> = cp
            .keys
            .iter()
            .chain(&cp.values)
            .map(|(f, _)| f.clone())
            .collect();
        let upd_names: Vec<String> = cp
            .values
            .iter()
            .chain(&cp.keys)
            .map(|(f, _)| f.clone())
            .collect();
        let del_names: Vec<String> = cp.keys.iter().map(|(f, _)| f.clone()).collect();
        let ins_out = untyped_plan(&ins_names, batch.schema_ref())?
            .apply(&batch)?
            .out;
        let upd_out = untyped_plan(&upd_names, batch.schema_ref())?
            .apply(&batch)?
            .out;
        let del_out = untyped_plan(&del_names, batch.schema_ref())?
            .apply(&batch)?
            .out;
        let ins_cols = Cols::new(&ins_out)?;
        let upd_cols = Cols::new(&upd_out)?;
        let del_cols = Cols::new(&del_out)?;
        let key_indices: Vec<usize> = cp
            .keys
            .iter()
            .map(|(f, _)| batch.schema().index_of(f).expect("checked"))
            .collect();

        let mut kept = Vec::with_capacity(batch.num_rows());
        let mut rejections = Vec::new();
        for row in 0..batch.num_rows() {
            let op = match classify(c, ops, row) {
                Ok(o) => o,
                Err(rej) => {
                    rejections.push(rej);
                    continue;
                }
            };
            if matches!(op, Op::Update | Op::Delete)
                && let Some(kname) = has_null_key(&batch, &key_indices, row)
            {
                rejections.push(
                    Rejection::new(row, "null_key", format!("Key field \"{kname}\" is null."))
                        .on_field(&kname),
                );
                continue;
            }
            let exec_res = match op {
                Op::Ignore => Ok(()),
                Op::Insert => {
                    let mut args = SqliteArguments::default();
                    for col in &ins_cols.0 {
                        add_sqlite(&mut args, col, row).map_err(bind_failed)?;
                    }
                    sqlx::query_with(AssertSqlSafe(ins_sql.as_str()), args)
                        .execute(&mut *conn)
                        .await
                        .map(drop)
                }
                Op::Update => match &upd_sql {
                    Some(sql) => {
                        let mut args = SqliteArguments::default();
                        for col in &upd_cols.0 {
                            add_sqlite(&mut args, col, row).map_err(bind_failed)?;
                        }
                        sqlx::query_with(AssertSqlSafe(sql.as_str()), args)
                            .execute(&mut *conn)
                            .await
                            .map(drop)
                    }
                    None => Ok(()),
                },
                Op::Delete => {
                    let mut args = SqliteArguments::default();
                    for col in &del_cols.0 {
                        add_sqlite(&mut args, col, row).map_err(bind_failed)?;
                    }
                    sqlx::query_with(AssertSqlSafe(del_sql.as_str()), args)
                        .execute(&mut *conn)
                        .await
                        .map(drop)
                }
            };
            match exec_res {
                Ok(()) => kept.push(row as u32),
                Err(e) => rejections.push(Rejection::new(row, "db_error", e.to_string())),
            }
        }
        if !kept.is_empty() && !io.output.send(take_kept(&batch, &kept)?).await {
            return Ok(());
        }
        if !io.output.reject(&batch, &rejections).await? {
            return Ok(());
        }
    }
    Ok(())
}

/// Diagnostic for database errors.
fn db_failed(e: impl std::fmt::Display) -> Diagnostic {
    Diagnostic::error("Synchronizing the table failed.").with_detail(e.to_string())
}

/// Diagnostic for binding errors.
fn bind_failed(e: impl std::fmt::Display) -> Diagnostic {
    Diagnostic::error("A value could not be bound to the SQL.").with_detail(e.to_string())
}
