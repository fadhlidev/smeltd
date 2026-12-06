//! Execution of [`super::TableCompare`] across PostgreSQL, MySQL/MariaDB, and SQLite.

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{Array as _, ArrayRef, Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use smeltd_core::{Diagnostic, KeyPath};
use sqlx::{AssertSqlSafe, Column as _, Executor as _, Row as _, SqlSafeStr as _, Statement as _};

use super::{Checked, TableName};
use crate::connections::{ConnectionRef, Database, Pool};
use crate::dialect::Dialect;
use crate::nodes::db_source::{connect_failed, not_read};
use crate::nodes::file_read::arrow_problem;
use crate::nodes::keys::find as find_field;
use crate::pipeline::{Node, NodeFuture, NodeIo};

/// Runnable `table_compare` node.
pub(super) struct Comparer {
    /// Validated configuration.
    spec: Checked,
}

impl Comparer {
    /// Creates a table comparer for `spec`.
    pub(super) fn new(spec: Checked) -> Self {
        Self { spec }
    }
}

/// Summary counts produced by comparing two tables.
#[derive(Debug, Default, Clone, Copy)]
struct DiffCounts {
    /// Total differences (`only_left + only_right + different`).
    nr_errors: i64,
    /// Total rows in reference table.
    nr_ref: i64,
    /// Total rows in comparison table.
    nr_cmp: i64,
    /// Rows only in reference table.
    nr_left: i64,
    /// Rows only in comparison table.
    nr_right: i64,
    /// Rows with matching key but different values.
    nr_diff: i64,
}

impl Node for Comparer {
    /// Opens connections and compares tables once (source mode) or per incoming record.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let ref_db = open_conn(&self.spec.reference_connection)?;
            let cmp_db = open_conn(&self.spec.compare_connection)?;
            let res = if io.input.is_source() {
                run_source(&self.spec, &ref_db, &cmp_db, &mut io).await
            } else {
                run_transform(&self.spec, &ref_db, &cmp_db, &mut io).await
            };
            ref_db.close().await;
            cmp_db.close().await;
            res
        })
    }
}

/// Opens a [`Database`] from a resolved [`ConnectionRef`].
fn open_conn(c: &ConnectionRef) -> Result<Database, Diagnostic> {
    match c {
        ConnectionRef::Resolved(conn) => Database::open(conn),
        ConnectionRef::Named(name) => Err(not_read(name)),
    }
}

/// Source mode: compares the fixed reference and comparison tables once.
async fn run_source(
    spec: &Checked,
    ref_db: &Database,
    cmp_db: &Database,
    io: &mut NodeIo,
) -> Result<(), Diagnostic> {
    let TableName::Fixed(ref rtable) = spec.reference_table else {
        return Err(Diagnostic::error(
            "\"reference_table_field\" requires an upstream input link.",
        )
        .at_path(KeyPath::root().key("reference_table_field")));
    };
    let TableName::Fixed(ref ctable) = spec.compare_table else {
        return Err(
            Diagnostic::error("\"compare_table_field\" requires an upstream input link.")
                .at_path(KeyPath::root().key("compare_table_field")),
        );
    };
    let counts = compare_tables(
        spec,
        ref_db,
        spec.reference_schema.as_deref(),
        rtable,
        cmp_db,
        spec.compare_schema.as_deref(),
        ctable,
    )
    .await?;
    let batch = build_summary_batch(spec, None, &[counts])?;
    let _ = io.output.send(batch).await;
    Ok(())
}

/// Transform mode: compares the tables named for each incoming record.
async fn run_transform(
    spec: &Checked,
    ref_db: &Database,
    cmp_db: &Database,
    io: &mut NodeIo,
) -> Result<(), Diagnostic> {
    while let Some(batch) = io.input.recv().await {
        if batch.num_rows() == 0 {
            continue;
        }
        let schema = batch.schema_ref();
        let ref_col = match &spec.reference_table {
            TableName::Fixed(_) => None,
            TableName::Field(f) => Some(find_field(
                schema,
                f,
                KeyPath::root().key("reference_table_field"),
            )?),
        };
        let cmp_col = match &spec.compare_table {
            TableName::Fixed(_) => None,
            TableName::Field(f) => Some(find_field(
                schema,
                f,
                KeyPath::root().key("compare_table_field"),
            )?),
        };

        let mut results = Vec::with_capacity(batch.num_rows());
        for row in 0..batch.num_rows() {
            let rtable = match (&spec.reference_table, ref_col) {
                (TableName::Fixed(t), _) => t.as_str(),
                (TableName::Field(f), Some(ci)) => text_at(batch.column(ci), row)
                    .filter(|s| !s.trim().is_empty())
                    .ok_or_else(|| {
                        Diagnostic::error(format!(
                            "Field \"{f}\" is null or empty on record {}.",
                            row + 1
                        ))
                    })?,
                _ => unreachable!(),
            };
            let ctable = match (&spec.compare_table, cmp_col) {
                (TableName::Fixed(t), _) => t.as_str(),
                (TableName::Field(f), Some(ci)) => text_at(batch.column(ci), row)
                    .filter(|s| !s.trim().is_empty())
                    .ok_or_else(|| {
                        Diagnostic::error(format!(
                            "Field \"{f}\" is null or empty on record {}.",
                            row + 1
                        ))
                    })?,
                _ => unreachable!(),
            };
            let counts = compare_tables(
                spec,
                ref_db,
                spec.reference_schema.as_deref(),
                rtable,
                cmp_db,
                spec.compare_schema.as_deref(),
                ctable,
            )
            .await?;
            results.push(counts);
        }

        let out = build_summary_batch(spec, Some(&batch), &results)?;
        if !io.output.send(out).await {
            break;
        }
    }
    Ok(())
}

/// Fetches both tables and computes exact key-aligned differences.
async fn compare_tables(
    spec: &Checked,
    ref_db: &Database,
    ref_schema: Option<&str>,
    ref_table: &str,
    cmp_db: &Database,
    cmp_schema: Option<&str>,
    cmp_table: &str,
) -> Result<DiffCounts, Diagnostic> {
    let ref_cols = describe_columns(ref_db, ref_schema, ref_table).await?;
    let cmp_cols = describe_columns(cmp_db, cmp_schema, cmp_table).await?;

    let key_set: HashSet<&str> = spec.key_fields.iter().map(String::as_str).collect();
    for k in &spec.key_fields {
        if !ref_cols.iter().any(|c| c == k) {
            return Err(Diagnostic::error(format!(
                "Key column \"{k}\" was not found in reference table \"{ref_table}\"."
            )));
        }
        if !cmp_cols.iter().any(|c| c == k) {
            return Err(Diagnostic::error(format!(
                "Key column \"{k}\" was not found in compare table \"{cmp_table}\"."
            )));
        }
    }

    // Compare every non-key, non-excluded column shared by reference table (must exist in compare table).
    let mut val_cols = Vec::new();
    for c in &ref_cols {
        if key_set.contains(c.as_str()) || spec.exclude_fields.contains(c.as_str()) {
            continue;
        }
        if !cmp_cols.iter().any(|cc| cc == c) {
            return Err(Diagnostic::error(format!(
                "Column \"{c}\" from reference table \"{ref_table}\" is missing in compare table \"{cmp_table}\"."
            )));
        }
        val_cols.push(c.clone());
    }

    let ref_rows =
        fetch_table_map(ref_db, ref_schema, ref_table, &spec.key_fields, &val_cols).await?;
    let cmp_rows =
        fetch_table_map(cmp_db, cmp_schema, cmp_table, &spec.key_fields, &val_cols).await?;

    let mut only_left: i64 = 0;
    let mut different: i64 = 0;
    for (k, rv) in &ref_rows {
        match cmp_rows.get(k) {
            None => only_left += 1,
            Some(cv) if cv != rv => different += 1,
            Some(_) => {}
        }
    }
    let only_right: i64 = i64::try_from(
        cmp_rows
            .keys()
            .filter(|k| !ref_rows.contains_key(*k))
            .count(),
    )
    .expect("fits i64");

    Ok(DiffCounts {
        nr_errors: only_left + only_right + different,
        nr_ref: i64::try_from(ref_rows.len()).expect("fits i64"),
        nr_cmp: i64::try_from(cmp_rows.len()).expect("fits i64"),
        nr_left: only_left,
        nr_right: only_right,
        nr_diff: different,
    })
}

/// Discovers the column names of `table` via `sqlx::Executor::describe`.
async fn describe_columns(
    db: &Database,
    schema: Option<&str>,
    table: &str,
) -> Result<Vec<String>, Diagnostic> {
    let fail = |e: &dyn std::fmt::Display| connect_failed(db, e);
    match &db.pool {
        Pool::Postgres(p) => {
            let mut conn = p.acquire().await.map_err(|e| fail(&e))?;
            let sql = format!(
                "SELECT * FROM {}",
                quote_table(Dialect::Postgres, schema, table)
            );
            let stmt = (&mut *conn)
                .prepare(AssertSqlSafe(sql).into_sql_str())
                .await
                .map_err(|e| {
                    Diagnostic::error(format!("Could not inspect table \"{table}\": {e}"))
                })?;
            Ok(stmt.columns().iter().map(|c| c.name().to_owned()).collect())
        }
        Pool::Mysql(p) => {
            let mut conn = p.acquire().await.map_err(|e| fail(&e))?;
            let sql = format!(
                "SELECT * FROM {}",
                quote_table(Dialect::Mysql, schema, table)
            );
            let stmt = (&mut *conn)
                .prepare(AssertSqlSafe(sql).into_sql_str())
                .await
                .map_err(|e| {
                    Diagnostic::error(format!("Could not inspect table \"{table}\": {e}"))
                })?;
            Ok(stmt.columns().iter().map(|c| c.name().to_owned()).collect())
        }
        Pool::Sqlite(p) => {
            let mut conn = p.acquire().await.map_err(|e| fail(&e))?;
            let sql = format!(
                "SELECT * FROM {}",
                quote_table(Dialect::Sqlite, schema, table)
            );
            let stmt = (&mut *conn)
                .prepare(AssertSqlSafe(sql).into_sql_str())
                .await
                .map_err(|e| {
                    Diagnostic::error(format!("Could not inspect table \"{table}\": {e}"))
                })?;
            Ok(stmt.columns().iter().map(|c| c.name().to_owned()).collect())
        }
        _ => Err(Diagnostic::error(format!(
            "table_compare does not support {} connections yet.",
            db.label
        ))),
    }
}

/// Reads `table` into a `BTreeMap<key_tuple, value_tuple>` with all columns cast to text.
async fn fetch_table_map(
    db: &Database,
    schema: Option<&str>,
    table: &str,
    keys: &[String],
    vals: &[String],
) -> Result<BTreeMap<Vec<Option<String>>, Vec<Option<String>>>, Diagnostic> {
    let fail = |e: &dyn std::fmt::Display| connect_failed(db, e);
    let dialect = match &db.pool {
        Pool::Postgres(_) => Dialect::Postgres,
        Pool::Mysql(_) => Dialect::Mysql,
        Pool::Sqlite(_) => Dialect::Sqlite,
        _ => {
            return Err(Diagnostic::error(format!(
                "table_compare does not support {} connections yet.",
                db.label
            )));
        }
    };
    let cast = |col: &str| {
        let q = dialect.quote(col);
        match dialect {
            Dialect::Mysql => format!("CAST({q} AS CHAR)"),
            _ => format!("CAST({q} AS TEXT)"),
        }
    };
    let mut select_parts: Vec<String> = keys.iter().map(|k| cast(k)).collect();
    select_parts.extend(vals.iter().map(|v| cast(v)));
    let sql = format!(
        "SELECT {} FROM {}",
        select_parts.join(", "),
        quote_table(dialect, schema, table)
    );
    let klen = keys.len();
    let total = klen + vals.len();
    let mut map = BTreeMap::new();

    match &db.pool {
        Pool::Postgres(p) => {
            let mut conn = p.acquire().await.map_err(|e| fail(&e))?;
            let rows = sqlx::query(AssertSqlSafe(sql.as_str()))
                .fetch_all(&mut *conn)
                .await
                .map_err(|e| Diagnostic::error(format!("Could not read \"{table}\": {e}")))?;
            for r in rows {
                let mut k = Vec::with_capacity(klen);
                let mut v = Vec::with_capacity(total - klen);
                for i in 0..klen {
                    k.push(r.try_get::<Option<String>, _>(i).unwrap_or(None));
                }
                for i in klen..total {
                    v.push(r.try_get::<Option<String>, _>(i).unwrap_or(None));
                }
                map.insert(k, v);
            }
        }
        Pool::Mysql(p) => {
            let mut conn = p.acquire().await.map_err(|e| fail(&e))?;
            let rows = sqlx::query(AssertSqlSafe(sql.as_str()))
                .fetch_all(&mut *conn)
                .await
                .map_err(|e| Diagnostic::error(format!("Could not read \"{table}\": {e}")))?;
            for r in rows {
                let mut k = Vec::with_capacity(klen);
                let mut v = Vec::with_capacity(total - klen);
                for i in 0..klen {
                    k.push(r.try_get::<Option<String>, _>(i).unwrap_or(None));
                }
                for i in klen..total {
                    v.push(r.try_get::<Option<String>, _>(i).unwrap_or(None));
                }
                map.insert(k, v);
            }
        }
        Pool::Sqlite(p) => {
            let mut conn = p.acquire().await.map_err(|e| fail(&e))?;
            let rows = sqlx::query(AssertSqlSafe(sql.as_str()))
                .fetch_all(&mut *conn)
                .await
                .map_err(|e| Diagnostic::error(format!("Could not read \"{table}\": {e}")))?;
            for r in rows {
                let mut k = Vec::with_capacity(klen);
                let mut v = Vec::with_capacity(total - klen);
                for i in 0..klen {
                    k.push(r.try_get::<Option<String>, _>(i).unwrap_or(None));
                }
                for i in klen..total {
                    v.push(r.try_get::<Option<String>, _>(i).unwrap_or(None));
                }
                map.insert(k, v);
            }
        }
        _ => unreachable!(),
    }
    Ok(map)
}

/// Quotes an optional `schema.table` reference for `dialect`.
fn quote_table(dialect: Dialect, schema: Option<&str>, table: &str) -> String {
    match schema {
        Some(s) => format!("{}.{}", dialect.quote(s), dialect.quote(table)),
        None => dialect.quote(table),
    }
}

/// Appends the 6 summary `Int64` columns to `input` (or creates a standalone batch in source mode).
fn build_summary_batch(
    spec: &Checked,
    input: Option<&RecordBatch>,
    counts: &[DiffCounts],
) -> Result<RecordBatch, Diagnostic> {
    let mut fields: Vec<Field> = match input {
        Some(b) => b
            .schema()
            .fields()
            .iter()
            .map(|f| f.as_ref().clone())
            .collect(),
        None => Vec::with_capacity(6),
    };
    let mut cols: Vec<ArrayRef> = match input {
        Some(b) => b.columns().to_vec(),
        None => Vec::with_capacity(6),
    };
    let summary_specs: [(&str, Vec<i64>); 6] = [
        (
            &spec.out.nr_errors,
            counts.iter().map(|c| c.nr_errors).collect(),
        ),
        (&spec.out.nr_ref, counts.iter().map(|c| c.nr_ref).collect()),
        (&spec.out.nr_cmp, counts.iter().map(|c| c.nr_cmp).collect()),
        (
            &spec.out.nr_left,
            counts.iter().map(|c| c.nr_left).collect(),
        ),
        (
            &spec.out.nr_right,
            counts.iter().map(|c| c.nr_right).collect(),
        ),
        (
            &spec.out.nr_diff,
            counts.iter().map(|c| c.nr_diff).collect(),
        ),
    ];
    for (name, vals) in summary_specs {
        fields.push(Field::new(name, DataType::Int64, false));
        cols.push(Arc::new(Int64Array::from(vals)) as ArrayRef);
    }
    let meta = input
        .map(|b| b.schema().metadata().clone())
        .unwrap_or_default();
    RecordBatch::try_new(Arc::new(Schema::new_with_metadata(fields, meta)), cols)
        .map_err(arrow_problem)
}

/// Reads text at `row` from a string column.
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
