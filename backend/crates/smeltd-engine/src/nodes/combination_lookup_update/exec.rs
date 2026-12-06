//! Execution of [`super::CombinationLookupUpdate`].

use std::collections::HashSet;
use std::sync::Arc;

use arrow_array::{ArrayRef, Int64Array, RecordBatch};
use arrow_row::{RowConverter, SortField};
use arrow_schema::{DataType, Field, Schema};
use chrono::Utc;
use crc32fast::Hasher;
use hashbrown::HashMap;
use smeltd_core::{Diagnostic, KeyPath};

use super::Checked;
use crate::connections::{Database, Pool};
use crate::nodes::db_source::{Source, connect_failed, not_read};
use crate::nodes::dw_sql::{DbConn, DbVal};
use crate::nodes::file_read::arrow_problem;
use crate::nodes::keys::find as find_field;
use crate::nodes::postgres::close;
use crate::pipeline::{Node, NodeFuture, NodeIo};

/// Runnable `combination_lookup_update` node.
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
    /// Connects, looks up or inserts each record's key combination, and attaches `technical_key_field`.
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
                            "combination_lookup_update does not support {} connections yet.",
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

/// Processes every incoming batch, caching looked-up/inserted technical keys.
async fn run_batches(
    spec: &Checked,
    conn: &mut DbConn<'_>,
    io: &mut NodeIo,
) -> Result<(), Diagnostic> {
    let table_sql = conn.quote_table(spec.schema.as_deref(), &spec.table);
    let tk_col = conn.quote(&spec.technical_key);
    let mut next_key: Option<i64> = None;
    let mut cache: HashMap<Vec<u8>, i64> = HashMap::new();

    while let Some(batch) = io.input.recv().await {
        if batch.num_rows() == 0 {
            continue;
        }
        let schema = batch.schema_ref();
        let mut key_indices = Vec::with_capacity(spec.keys.len());
        let mut sort_fields = Vec::with_capacity(spec.keys.len());
        for (i, k) in spec.keys.iter().enumerate() {
            let idx = find_field(
                schema,
                &k.name,
                KeyPath::root().key("keys").index(i).key("name"),
            )?;
            key_indices.push(idx);
            sort_fields.push(SortField::new(schema.field(idx).data_type().clone()));
        }
        if schema.field_with_name(&spec.technical_key_field).is_ok() {
            return Err(Diagnostic::error(format!(
                "The records already have a field \"{}\". Pick another \"technical_key_field\".",
                spec.technical_key_field
            ))
            .at_path(KeyPath::root().key("technical_key_field")));
        }

        let conv = RowConverter::new(sort_fields).map_err(arrow_problem)?;
        let key_cols: Vec<ArrayRef> = key_indices
            .iter()
            .map(|&i| batch.column(i).clone())
            .collect();
        let encoded_rows = conv.convert_columns(&key_cols).map_err(arrow_problem)?;

        let mut tk_values: Vec<Option<i64>> = Vec::with_capacity(batch.num_rows());
        for row in 0..batch.num_rows() {
            let encoded = encoded_rows.row(row);
            let row_bytes = encoded.as_ref();
            if spec.cache_size > 0
                && let Some(&cached_tk) = cache.get(row_bytes)
            {
                tk_values.push(Some(cached_tk));
                continue;
            }

            let mut vals = Vec::with_capacity(key_cols.len());
            for col in &key_cols {
                vals.push(DbVal::from_array(col, row)?);
            }
            let hash = spec.hash_field.as_ref().map(|_| crc32_of(row_bytes));

            let found = lookup_combo(conn, spec, &table_sql, &tk_col, &vals, hash).await?;
            let tk = match found {
                Some(id) => Some(id),
                None if spec.update => {
                    let id = allocate_key(conn, &table_sql, &tk_col, &mut next_key).await?;
                    insert_combo(conn, spec, &table_sql, &tk_col, id, &vals, hash).await?;
                    Some(id)
                }
                None => None,
            };

            if let Some(id) = tk
                && spec.cache_size > 0
            {
                if cache.len() >= spec.cache_size {
                    cache.clear();
                }
                cache.insert(row_bytes.to_vec(), id);
            }
            tk_values.push(tk);
        }

        let out = build_output_batch(spec, &batch, &key_indices, tk_values)?;
        if !io.output.send(out).await {
            break;
        }
    }
    Ok(())
}

/// Computes a deterministic CRC32 checksum of the encoded key bytes.
fn crc32_of(bytes: &[u8]) -> i64 {
    let mut h = Hasher::new();
    h.update(bytes);
    i64::from(h.finalize())
}

/// Queries `table` for a row matching `vals` (handling `NULL` via `IS NULL`).
async fn lookup_combo(
    conn: &mut DbConn<'_>,
    spec: &Checked,
    table_sql: &str,
    tk_col: &str,
    vals: &[DbVal],
    hash: Option<i64>,
) -> Result<Option<i64>, Diagnostic> {
    let mut clauses = Vec::with_capacity(vals.len() + 1);
    let mut params = Vec::with_capacity(vals.len() + 1);
    if let (Some(hf), Some(hv)) = (&spec.hash_field, hash) {
        let ph = conn.placeholder(params.len() + 1);
        clauses.push(format!("{} = {ph}", conn.quote(hf)));
        params.push(DbVal::Int(hv));
    }
    for (k, v) in spec.keys.iter().zip(vals) {
        let col = conn.quote(k.column());
        if matches!(v, DbVal::Null) {
            clauses.push(format!("{col} IS NULL"));
        } else {
            let ph = conn.placeholder(params.len() + 1);
            clauses.push(format!("{col} = {ph}"));
            params.push(v.clone());
        }
    }
    let sql = format!(
        "SELECT {tk_col} FROM {table_sql} WHERE {}",
        clauses.join(" AND ")
    );
    conn.fetch_opt_i64(&sql, &params).await.map_err(|e| {
        Diagnostic::error(format!("Combination lookup failed on {table_sql}: {e}")).with_detail(sql)
    })
}

/// Initializes `next_key` from `COALESCE(MAX(tk), 0) + 1` once, then increments.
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

/// Inserts a new key combination row with surrogate key `id`.
async fn insert_combo(
    conn: &mut DbConn<'_>,
    spec: &Checked,
    table_sql: &str,
    tk_col: &str,
    id: i64,
    vals: &[DbVal],
    hash: Option<i64>,
) -> Result<(), Diagnostic> {
    let mut cols = vec![tk_col.to_owned()];
    let mut params = vec![DbVal::Int(id)];
    for (k, v) in spec.keys.iter().zip(vals) {
        cols.push(conn.quote(k.column()));
        params.push(v.clone());
    }
    if let (Some(hf), Some(hv)) = (&spec.hash_field, hash) {
        cols.push(conn.quote(hf));
        params.push(DbVal::Int(hv));
    }
    if let Some(ref uf) = spec.last_update_field {
        cols.push(conn.quote(uf));
        params.push(DbVal::Text(Utc::now().to_rfc3339()));
    }
    let phs: Vec<String> = (1..=params.len()).map(|i| conn.placeholder(i)).collect();
    let sql = format!(
        "INSERT INTO {table_sql} ({}) VALUES ({})",
        cols.join(", "),
        phs.join(", ")
    );
    conn.execute(&sql, &params).await.map_err(|e| {
        Diagnostic::error(format!(
            "Could not insert junk dimension row into {table_sql}: {e}"
        ))
        .with_detail(sql)
    })
}

/// Attaches `technical_key_field` to `batch`, dropping key columns when `replace_fields` is true.
fn build_output_batch(
    spec: &Checked,
    batch: &RecordBatch,
    key_indices: &[usize],
    tk_values: Vec<Option<i64>>,
) -> Result<RecordBatch, Diagnostic> {
    let drop_set: HashSet<usize> = if spec.replace_fields {
        key_indices.iter().copied().collect()
    } else {
        HashSet::new()
    };
    let mut fields = Vec::with_capacity(batch.num_columns() + 1);
    let mut cols = Vec::with_capacity(batch.num_columns() + 1);
    for (i, f) in batch.schema().fields().iter().enumerate() {
        if !drop_set.contains(&i) {
            fields.push(f.as_ref().clone());
            cols.push(batch.column(i).clone());
        }
    }
    fields.push(Field::new(&spec.technical_key_field, DataType::Int64, true));
    cols.push(Arc::new(Int64Array::from(tk_values)) as ArrayRef);
    let schema = Arc::new(Schema::new_with_metadata(
        fields,
        batch.schema().metadata().clone(),
    ));
    RecordBatch::try_new(schema, cols).map_err(arrow_problem)
}
