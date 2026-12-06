//! Execution of [`super::DimensionLookupUpdate`] (SCD Type 1 & Type 2).

use std::sync::Arc;

use arrow_array::{ArrayRef, Int64Array, RecordBatch, UInt32Array};
use arrow_schema::{DataType, Field, Schema};
use arrow_select::take::take;
use chrono::Utc;
use smeltd_core::{Diagnostic, KeyPath};

use super::{Checked, DimUpdate};
use crate::connections::{Database, Pool};
use crate::dialect::Dialect;
use crate::nodes::db_source::{Source, connect_failed, not_read};
use crate::nodes::dw_sql::{DbConn, DbVal};
use crate::nodes::file_read::arrow_problem;
use crate::nodes::keys::find as find_field;
use crate::nodes::postgres::close;
use crate::pipeline::{Node, NodeFuture, NodeIo, Rejection};

/// Runnable `dimension_lookup_update` node.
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

impl Node for Runner {
    /// Connects, maintains or queries the SCD dimension table, and attaches `technical_key_field`.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            match &self.spec.source {
                Source::Login(server) => {
                    let mut conn = server.connect().await?;
                    let res = run_on(&self.spec, DbConn::Pg(&mut conn), &mut io).await;
                    close(conn).await;
                    res
                }
                Source::Connection(c) => {
                    let db = Database::open(c)?;
                    let fail = |e: &dyn std::fmt::Display| connect_failed(&db, e);
                    let res = match &db.pool {
                        Pool::Postgres(p) => {
                            let mut conn = p.acquire().await.map_err(|e| fail(&e))?;
                            run_on(&self.spec, DbConn::Pg(&mut conn), &mut io).await
                        }
                        Pool::Mysql(p) => {
                            let mut conn = p.acquire().await.map_err(|e| fail(&e))?;
                            run_on(&self.spec, DbConn::Mysql(&mut conn), &mut io).await
                        }
                        Pool::Sqlite(p) => {
                            let mut conn = p.acquire().await.map_err(|e| fail(&e))?;
                            run_on(&self.spec, DbConn::Sqlite(&mut conn), &mut io).await
                        }
                        _ => Err(Diagnostic::error(format!(
                            "dimension_lookup_update does not support {} connections yet.",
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

/// Runs inside an optional transaction on `conn`.
async fn run_on(spec: &Checked, mut conn: DbConn<'_>, io: &mut NodeIo) -> Result<(), Diagnostic> {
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

/// Processes every incoming batch against the dimension table.
async fn run_batches(
    spec: &Checked,
    conn: &mut DbConn<'_>,
    io: &mut NodeIo,
) -> Result<(), Diagnostic> {
    let table_sql = conn.quote_table(spec.schema.as_deref(), &spec.table);
    let tk_col = conn.quote(&spec.technical_key);
    let mut next_key: Option<i64> = None;

    while let Some(batch) = io.input.recv().await {
        if batch.num_rows() == 0 {
            continue;
        }
        let schema = batch.schema_ref();
        let mut key_indices = Vec::with_capacity(spec.keys.len());
        for (i, k) in spec.keys.iter().enumerate() {
            key_indices.push(find_field(
                schema,
                &k.name,
                KeyPath::root().key("keys").index(i).key("name"),
            )?);
        }
        let mut field_indices = Vec::with_capacity(spec.fields.len());
        for (i, f) in spec.fields.iter().enumerate() {
            field_indices.push(find_field(
                schema,
                &f.name,
                KeyPath::root().key("fields").index(i).key("name"),
            )?);
        }
        let date_index = match &spec.stream_date_field {
            Some(df) => Some(find_field(
                schema,
                df,
                KeyPath::root().key("stream_date_field"),
            )?),
            None => None,
        };
        if schema.field_with_name(&spec.technical_key_field).is_ok() {
            return Err(Diagnostic::error(format!(
                "The records already have a field \"{}\". Pick another \"technical_key_field\".",
                spec.technical_key_field
            ))
            .at_path(KeyPath::root().key("technical_key_field")));
        }

        let mut kept: Vec<u32> = Vec::with_capacity(batch.num_rows());
        let mut tk_values: Vec<Option<i64>> = Vec::with_capacity(batch.num_rows());
        let mut rejections: Vec<Rejection> = Vec::new();

        for row in 0..batch.num_rows() {
            let mut key_vals = Vec::with_capacity(key_indices.len());
            let mut null_key: Option<&str> = None;
            for (k, &ki) in spec.keys.iter().zip(&key_indices) {
                let v = DbVal::from_array(batch.column(ki), row)?;
                if matches!(v, DbVal::Null) {
                    null_key = Some(&k.name);
                    break;
                }
                key_vals.push(v);
            }
            if let Some(kname) = null_key {
                rejections.push(
                    Rejection::new(row, "null_key", format!("Key field \"{kname}\" is null."))
                        .on_field(kname),
                );
                continue;
            }

            let eff_date = match date_index {
                Some(di) => DbVal::from_array(batch.column(di), row)?
                    .as_comparable_text()
                    .unwrap_or_else(now_iso),
                None => now_iso(),
            };

            let tk = if spec.update {
                let mut attr_vals = Vec::with_capacity(field_indices.len());
                for &fi in &field_indices {
                    attr_vals.push(DbVal::from_array(batch.column(fi), row)?);
                }
                Some(
                    apply_scd(
                        conn,
                        spec,
                        &table_sql,
                        &tk_col,
                        &key_vals,
                        &attr_vals,
                        &eff_date,
                        &mut next_key,
                    )
                    .await?,
                )
            } else {
                lookup_at_date(conn, spec, &table_sql, &tk_col, &key_vals, &eff_date).await?
            };

            kept.push(u32::try_from(row).expect("batch fits u32"));
            tk_values.push(tk);
        }

        if !rejections.is_empty() {
            io.output.reject(&batch, &rejections).await?;
        }
        if !kept.is_empty() {
            let out = build_output(spec, &batch, &kept, tk_values)?;
            if !io.output.send(out).await {
                break;
            }
        }
    }
    Ok(())
}

/// Formats the current UTC timestamp as `YYYY-MM-DD HH:MM:SS`.
fn now_iso() -> String {
    Utc::now().format("%Y-%m-%d %H:%M:%S").to_string()
}

/// SQL expression casting `col` to text for dialect-portable attribute comparison.
fn cast_text(dialect: Dialect, quoted_col: &str) -> String {
    match dialect {
        Dialect::Mysql => format!("CAST({quoted_col} AS CHAR)"),
        _ => format!("CAST({quoted_col} AS TEXT)"),
    }
}

/// Point-in-time lookup (`update: false`): finds the version covering `eff_date`.
async fn lookup_at_date(
    conn: &mut DbConn<'_>,
    spec: &Checked,
    table_sql: &str,
    tk_col: &str,
    key_vals: &[DbVal],
    eff_date: &str,
) -> Result<Option<i64>, Diagnostic> {
    let mut clauses = Vec::with_capacity(key_vals.len() + 2);
    let mut params = Vec::with_capacity(key_vals.len() + 2);
    for (k, v) in spec.keys.iter().zip(key_vals) {
        let ph = conn.placeholder(params.len() + 1);
        clauses.push(format!("{} = {ph}", conn.quote(k.column())));
        params.push(v.clone());
    }
    let p_from = conn.placeholder(params.len() + 1);
    clauses.push(format!("{} <= {p_from}", conn.quote(&spec.date_from_field)));
    params.push(DbVal::Text(eff_date.to_owned()));
    let p_to = conn.placeholder(params.len() + 1);
    clauses.push(format!("{} > {p_to}", conn.quote(&spec.date_to_field)));
    params.push(DbVal::Text(eff_date.to_owned()));

    let sql = format!(
        "SELECT {tk_col} FROM {table_sql} WHERE {} ORDER BY {} DESC LIMIT 1",
        clauses.join(" AND "),
        conn.quote(&spec.version_field)
    );
    conn.fetch_opt_i64(&sql, &params).await.map_err(|e| {
        Diagnostic::error(format!("Dimension lookup failed on {table_sql}: {e}")).with_detail(sql)
    })
}

/// Applies SCD Type 1 / Type 2 maintenance for one record and returns its technical key.
#[allow(clippy::too_many_arguments)]
async fn apply_scd(
    conn: &mut DbConn<'_>,
    spec: &Checked,
    table_sql: &str,
    tk_col: &str,
    key_vals: &[DbVal],
    attr_vals: &[DbVal],
    eff_date: &str,
    next_key: &mut Option<i64>,
) -> Result<i64, Diagnostic> {
    let dialect = conn.dialect();
    let ver_col = conn.quote(&spec.version_field);
    let mut select_cols = vec![tk_col.to_owned(), ver_col.clone()];
    for f in &spec.fields {
        select_cols.push(cast_text(dialect, &conn.quote(f.column())));
    }
    let mut where_parts = Vec::with_capacity(key_vals.len());
    for (i, k) in spec.keys.iter().enumerate() {
        let ph = conn.placeholder(i + 1);
        where_parts.push(format!("{} = {ph}", conn.quote(k.column())));
    }
    let select_sql = format!(
        "SELECT {} FROM {table_sql} WHERE {} ORDER BY {ver_col} DESC LIMIT 1",
        select_cols.join(", "),
        where_parts.join(" AND ")
    );
    let existing = conn
        .fetch_opt_dim_row(&select_sql, key_vals, spec.fields.len())
        .await
        .map_err(|e| {
            Diagnostic::error(format!("Dimension query failed on {table_sql}: {e}"))
                .with_detail(select_sql)
        })?;

    let Some((cur_tk, cur_ver, cur_attrs)) = existing else {
        // Brand-new natural key: insert version 1.
        let id = allocate_key(conn, table_sql, tk_col, next_key).await?;
        insert_version(
            conn,
            spec,
            table_sql,
            tk_col,
            id,
            1,
            &spec.min_date,
            &spec.max_date,
            key_vals,
            attr_vals,
        )
        .await?;
        return Ok(id);
    };

    let mut need_scd2 = false;
    let mut scd1_updates: Vec<usize> = Vec::new();
    let mut punch_updates: Vec<usize> = Vec::new();
    for (i, ((f, new_v), old_t)) in spec
        .fields
        .iter()
        .zip(attr_vals)
        .zip(&cur_attrs)
        .enumerate()
    {
        if new_v.as_comparable_text().as_deref() != old_t.as_deref() {
            match f.update {
                DimUpdate::Insert => need_scd2 = true,
                DimUpdate::Update => scd1_updates.push(i),
                DimUpdate::PunchThrough => punch_updates.push(i),
            }
        }
    }

    if !punch_updates.is_empty() {
        punch_through(conn, spec, table_sql, key_vals, attr_vals, &punch_updates).await?;
    }

    if need_scd2 {
        // Close current version and open version cur_ver + 1.
        let close_sql = format!(
            "UPDATE {table_sql} SET {} = {} WHERE {tk_col} = {}",
            conn.quote(&spec.date_to_field),
            conn.placeholder(1),
            conn.placeholder(2)
        );
        conn.execute(
            &close_sql,
            &[DbVal::Text(eff_date.to_owned()), DbVal::Int(cur_tk)],
        )
        .await
        .map_err(|e| {
            Diagnostic::error(format!("Could not close dimension version: {e}"))
                .with_detail(close_sql)
        })?;

        let new_tk = allocate_key(conn, table_sql, tk_col, next_key).await?;
        insert_version(
            conn,
            spec,
            table_sql,
            tk_col,
            new_tk,
            cur_ver + 1,
            eff_date,
            &spec.max_date,
            key_vals,
            attr_vals,
        )
        .await?;
        return Ok(new_tk);
    }

    if !scd1_updates.is_empty() {
        let mut sets = Vec::with_capacity(scd1_updates.len());
        let mut params = Vec::with_capacity(scd1_updates.len() + 1);
        for &i in &scd1_updates {
            let ph = conn.placeholder(params.len() + 1);
            sets.push(format!("{} = {ph}", conn.quote(spec.fields[i].column())));
            params.push(attr_vals[i].clone());
        }
        let tk_ph = conn.placeholder(params.len() + 1);
        params.push(DbVal::Int(cur_tk));
        let upd_sql = format!(
            "UPDATE {table_sql} SET {} WHERE {tk_col} = {tk_ph}",
            sets.join(", ")
        );
        conn.execute(&upd_sql, &params).await.map_err(|e| {
            Diagnostic::error(format!("Could not update dimension row: {e}")).with_detail(upd_sql)
        })?;
    }

    Ok(cur_tk)
}

/// Applies `punch_through` updates to every version matching `key_vals`.
async fn punch_through(
    conn: &mut DbConn<'_>,
    spec: &Checked,
    table_sql: &str,
    key_vals: &[DbVal],
    attr_vals: &[DbVal],
    indices: &[usize],
) -> Result<(), Diagnostic> {
    let mut sets = Vec::with_capacity(indices.len());
    let mut params = Vec::with_capacity(indices.len() + key_vals.len());
    for &i in indices {
        let ph = conn.placeholder(params.len() + 1);
        sets.push(format!("{} = {ph}", conn.quote(spec.fields[i].column())));
        params.push(attr_vals[i].clone());
    }
    let mut wheres = Vec::with_capacity(key_vals.len());
    for (k, v) in spec.keys.iter().zip(key_vals) {
        let ph = conn.placeholder(params.len() + 1);
        wheres.push(format!("{} = {ph}", conn.quote(k.column())));
        params.push(v.clone());
    }
    let sql = format!(
        "UPDATE {table_sql} SET {} WHERE {}",
        sets.join(", "),
        wheres.join(" AND ")
    );
    conn.execute(&sql, &params).await.map_err(|e| {
        Diagnostic::error(format!("Could not punch-through dimension rows: {e}")).with_detail(sql)
    })
}

/// Allocates the next surrogate technical key.
async fn allocate_key(
    conn: &mut DbConn<'_>,
    table_sql: &str,
    tk_col: &str,
    next_key: &mut Option<i64>,
) -> Result<i64, Diagnostic> {
    let next = match next_key {
        Some(n) => {
            let id = *n;
            *n += 1;
            id
        }
        None => {
            let sql = format!("SELECT COALESCE(MAX({tk_col}), 0) FROM {table_sql}");
            let max_id = conn.fetch_opt_i64(&sql, &[]).await.map_err(|e| {
                Diagnostic::error(format!("Could not read max technical key: {e}")).with_detail(sql)
            })?;
            let id = max_id.unwrap_or(0) + 1;
            *next_key = Some(id + 1);
            id
        }
    };
    Ok(next)
}

/// Inserts one dimension version row.
#[allow(clippy::too_many_arguments)]
async fn insert_version(
    conn: &mut DbConn<'_>,
    spec: &Checked,
    table_sql: &str,
    tk_col: &str,
    tk: i64,
    version: i64,
    date_from: &str,
    date_to: &str,
    key_vals: &[DbVal],
    attr_vals: &[DbVal],
) -> Result<(), Diagnostic> {
    let mut cols = vec![
        tk_col.to_owned(),
        conn.quote(&spec.version_field),
        conn.quote(&spec.date_from_field),
        conn.quote(&spec.date_to_field),
    ];
    let mut params = vec![
        DbVal::Int(tk),
        DbVal::Int(version),
        DbVal::Text(date_from.to_owned()),
        DbVal::Text(date_to.to_owned()),
    ];
    for (k, v) in spec.keys.iter().zip(key_vals) {
        cols.push(conn.quote(k.column()));
        params.push(v.clone());
    }
    for (f, v) in spec.fields.iter().zip(attr_vals) {
        cols.push(conn.quote(f.column()));
        params.push(v.clone());
    }
    let phs: Vec<String> = (1..=params.len()).map(|i| conn.placeholder(i)).collect();
    let sql = format!(
        "INSERT INTO {table_sql} ({}) VALUES ({})",
        cols.join(", "),
        phs.join(", ")
    );
    conn.execute(&sql, &params).await.map_err(|e| {
        Diagnostic::error(format!(
            "Could not insert dimension version into {table_sql}: {e}"
        ))
        .with_detail(sql)
    })
}

/// Builds the output batch for kept rows with `technical_key_field` appended.
fn build_output(
    spec: &Checked,
    batch: &RecordBatch,
    kept: &[u32],
    tk_values: Vec<Option<i64>>,
) -> Result<RecordBatch, Diagnostic> {
    let mut fields: Vec<Field> = batch
        .schema()
        .fields()
        .iter()
        .map(|f| f.as_ref().clone())
        .collect();
    fields.push(Field::new(&spec.technical_key_field, DataType::Int64, true));
    let mut cols: Vec<ArrayRef> = if kept.len() == batch.num_rows() {
        batch.columns().to_vec()
    } else {
        let idx = UInt32Array::from(kept.to_vec());
        batch
            .columns()
            .iter()
            .map(|c| take(c.as_ref(), &idx, None))
            .collect::<Result<_, _>>()
            .map_err(arrow_problem)?
    };
    cols.push(Arc::new(Int64Array::from(tk_values)) as ArrayRef);
    let schema = Arc::new(Schema::new_with_metadata(
        fields,
        batch.schema().metadata().clone(),
    ));
    RecordBatch::try_new(schema, cols).map_err(arrow_problem)
}
