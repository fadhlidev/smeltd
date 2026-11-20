//! Looking up in MySQL, MariaDB, SQLite or SQL Server: per batch, the keys
//! go into a temporary key table (bulk loaded on SQL Server when they fit,
//! insert statements otherwise), and one query
//! joins them to the table's rows, ordered by record.
//!
//! The added fields are typed from the table's declared column types (as
//! `table_input` types them), so every batch sends the same fields whatever
//! values come back.

use std::sync::Arc;

use arrow_array::cast::AsArray as _;
use arrow_array::types::Int64Type;
use arrow_array::{ArrayRef, Int64Array, RecordBatch, UInt32Array};
use arrow_cast::{CastOptions, cast_with_options};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use smeltd_core::{Diagnostic, ValueType};

use super::bind::{ROW, at, column, kept_rows, pick, sent_schema, several};
use super::lookup::send;
use super::{Checked, Multiple};
use crate::connections::Database;
use crate::dialect::Dialect;
use crate::nodes::file_read::arrow_problem;
use crate::nodes::plan_cache::PlanCache;
use crate::nodes::postgres::fields::FieldColumn;
use crate::nodes::postgres::plan::{Plan, TableColumn};
use crate::nodes::sql_write::{
    Conn, InsertCache, Table, column_type, drop_temp, empty_copy, int_type, temp_name,
};
use crate::pipeline::NodeIo;
use crate::types::{self, DEFAULT_SCALE};

/// What failures of the lookup say it was doing.
const WHAT: &str = "Looking up in table";

/// The work for one set of incoming fields.
struct Bound {
    /// Key fields to key columns.
    plan: Plan,
    /// Fields of the records sent on: incoming plus added.
    out: SchemaRef,
}

/// What a run holds on its connection.
struct Session {
    /// The table looked in.
    table: Table,
    /// The temporary key table.
    stage: Table,
    /// Columns of the table, for binding the keys.
    columns: Vec<TableColumn>,
    /// Columns of the key table: the keys, then [`ROW`].
    staged: Vec<String>,
    /// The matching query.
    query: String,
    /// Fields added to the records.
    added: SchemaRef,
}

/// Looks up every batch of `io` in `db`, in one transaction that changes
/// nothing but the temporary key table.
///
/// # Errors
/// The database can't be reached, a column is missing or can't be read,
/// a key doesn't bind, several rows match under `multiple: fail`, or the
/// database refuses a statement.
pub(super) async fn run(c: &Checked, db: &Database, io: &mut NodeIo) -> Result<(), Diagnostic> {
    let table = Table::new(c.schema.as_deref(), &c.table_name);
    let mut conn = Conn::begin(db, &table, WHAT).await?;
    let done = async {
        let s = open(c, &mut conn, table).await?;
        look_up_all(c, &s, &mut conn, io).await?;
        let dialect = conn.dialect();
        conn.run(
            &drop_temp(dialect, &quoted(dialect, &s.stage)),
            &s.table,
            WHAT,
        )
        .await
    }
    .await;
    match done {
        Ok(()) => {
            conn.commit(&Table::new(c.schema.as_deref(), &c.table_name))
                .await
        }
        Err(e) => {
            conn.rollback().await;
            Err(e)
        }
    }
}

/// `t` quoted for statements in `dialect`.
fn quoted(dialect: Dialect, t: &Table) -> String {
    dialect.table(t.schema.as_deref(), &t.name)
}

/// Checks the columns, makes the key table and the query.
///
/// # Errors
/// A column is missing or of a type that can't be read, or the database
/// refuses a statement.
async fn open(c: &Checked, conn: &mut Conn, table: Table) -> Result<Session, Diagnostic> {
    let dialect = conn.dialect();
    let columns = conn.columns(&table).await?;
    for (i, k) in c.keys.iter().enumerate() {
        column(&columns, k.column(), &table.label, &at("keys", i))?;
    }
    let mut added = Vec::with_capacity(c.values.len());
    let mut select = Vec::with_capacity(c.values.len() + 1);
    for (i, v) in c.values.iter().enumerate() {
        let col = column(&columns, &v.column, &table.label, &at("values", i))?;
        let ty = added_type(dialect, &col.type_name, &at("values", i))?;
        added.push(types::field(v.name(), ty, Some(DEFAULT_SCALE)));
        let value = format!("t.{}", dialect.quote(&v.column));
        select.push(if dialect == Dialect::Sqlite && ty != ValueType::Binary {
            // SQLite types each value, not the column: as text, every row
            // reads alike and is cast to the added field after.
            format!("CAST({value} AS TEXT)")
        } else {
            value
        });
    }
    let target = dialect.table(table.schema.as_deref(), &table.name);
    let mut stage = Table::new(None, &temp_name(dialect, "smeltd_keys"));
    stage.label.clone_from(&table.label);
    let keys: Vec<String> = c.keys.iter().map(|k| dialect.quote(k.column())).collect();
    let row = dialect.quote(ROW);
    let extra = format!(", CAST(0 AS {}) AS {row}", int_type(dialect));
    let stage_sql = quoted(dialect, &stage);
    conn.run(&drop_temp(dialect, &stage_sql), &table, WHAT)
        .await?;
    let create = empty_copy(dialect, &target, &keys, &stage_sql, &extra);
    conn.run(&create, &table, WHAT).await?;
    let mut order = vec![format!("k.{row}")];
    order.extend(select.iter().cloned());
    select.push(format!("k.{row}"));
    let on: Vec<String> = keys.iter().map(|k| format!("t.{k} = k.{k}")).collect();
    let query = format!(
        "SELECT {} FROM {stage_sql} AS k JOIN {target} AS t ON {} ORDER BY {}",
        select.join(", "),
        on.join(" AND "),
        order.join(", ")
    );
    let mut staged: Vec<String> = c.keys.iter().map(|k| k.column().to_owned()).collect();
    staged.push(ROW.to_owned());
    Ok(Session {
        table,
        stage,
        columns,
        staged,
        query,
        added: Arc::new(Schema::new(added)),
    })
}

/// The smeltd type of an added column of declared type `type_name`. SQLite
/// keeps any value in a column whose type it doesn't name: text then.
///
/// # Errors
/// A column type that can't be read, at `at`.
fn added_type(
    dialect: Dialect,
    type_name: &str,
    at: &smeltd_core::KeyPath,
) -> Result<ValueType, Diagnostic> {
    match dialect.value_type(type_name) {
        Some(t) => Ok(t),
        None if dialect == Dialect::Sqlite => Ok(ValueType::String),
        None => Err(Diagnostic::error(format!(
            "The column has the type {}, which can't be read.",
            type_name.to_lowercase()
        ))
        .at_path(at.clone())),
    }
}

/// Looks up every incoming batch, until nothing downstream listens.
///
/// # Errors
/// As [`run`].
async fn look_up_all(
    c: &Checked,
    s: &Session,
    conn: &mut Conn,
    io: &mut NodeIo,
) -> Result<(), Diagnostic> {
    let dialect = conn.dialect();
    let picks = FieldColumn::picks(&c.keys, "keys", false);
    let mut plans: PlanCache<Bound> = PlanCache::default();
    let mut inserts = InsertCache::default();
    let empty = format!("DELETE FROM {}", quoted(dialect, &s.stage));
    while let Some(batch) = io.input.recv().await {
        let bound = plans.get(batch.schema_ref(), |schema| {
            let plan = Plan::with_types(&picks, &s.columns, &s.table.label, schema, &|col, f| {
                column_type(dialect, col, f)
            })?;
            let out = sent_schema(c, &s.added, schema)?;
            Ok(Bound { plan, out })
        })?;
        let converted = bound.plan.apply(&batch)?;
        io.output.reject(&batch, &converted.rejected).await?;
        let kept = kept_rows(batch.num_rows(), &converted.rejected);
        if kept.is_empty() {
            continue;
        }
        conn.run(&empty, &s.table, WHAT).await?;
        let staged = with_row(&converted.out)?;
        conn.insert(&s.stage, &s.staged, &staged, &mut inserts)
            .await?;
        let mut read: Vec<RecordBatch> = Vec::new();
        conn.read(&s.query, &mut read, &s.table, WHAT).await?;
        let (found, added) = matched(c, &s.added, &read, &kept)?;
        if !send(c, io, &batch, &kept, &found, &added, &bound.out).await? {
            break;
        }
    }
    Ok(())
}

/// `batch` with each record's place in it added as [`ROW`].
///
/// # Errors
/// Only on a bug: the column fits the batch.
fn with_row(batch: &RecordBatch) -> Result<RecordBatch, Diagnostic> {
    let mut fields: Vec<Arc<Field>> = batch.schema().fields().iter().cloned().collect();
    fields.push(Arc::new(Field::new(ROW, DataType::Int64, false)));
    let mut cols: Vec<ArrayRef> = batch.columns().to_vec();
    let n = i64::try_from(batch.num_rows()).unwrap_or(i64::MAX);
    cols.push(Arc::new(Int64Array::from_iter_values(0..n)));
    RecordBatch::try_new(Arc::new(Schema::new(fields)), cols).map_err(arrow_problem)
}

/// From the query result `read` (the values, then the record's place,
/// ordered by place): the row of the added values for each of the `kept`
/// records, and those values typed as `added` says. The first row of a
/// record counts; `multiple: fail` fails on a second.
///
/// # Errors
/// A value that doesn't fit its added field, or several rows for a record
/// under `multiple: fail`.
fn matched(
    c: &Checked,
    added: &SchemaRef,
    read: &[RecordBatch],
    kept: &[u32],
) -> Result<(Vec<Option<u32>>, RecordBatch), Diagnostic> {
    let options = CastOptions {
        safe: false,
        ..CastOptions::default()
    };
    let n = added.fields().len();
    let mut found: Vec<Option<u32>> = vec![None; kept.len()];
    let mut parts: Vec<Vec<ArrayRef>> = vec![Vec::new(); n];
    let mut got = 0_u32;
    for b in read {
        let places =
            cast_with_options(b.column(n), &DataType::Int64, &options).map_err(arrow_problem)?;
        let mut take: Vec<u32> = Vec::new();
        for (i, place) in places.as_primitive::<Int64Type>().iter().enumerate() {
            let place = usize::try_from(place.unwrap_or_default()).unwrap_or_default();
            if found[place].is_some() {
                if c.multiple == Multiple::Fail {
                    return Err(several(c, kept[place]));
                }
                continue;
            }
            found[place] = Some(got);
            got += 1;
            take.push(u32::try_from(i).unwrap_or_default());
        }
        let picked = pick(&b.columns()[..n], &UInt32Array::from(take))?;
        for ((part, array), field) in parts.iter_mut().zip(picked).zip(added.fields()) {
            let typed = cast_with_options(&array, field.data_type(), &options).map_err(|e| {
                Diagnostic::error(format!(
                    "A value of column \"{}\" doesn't fit the added field.",
                    field.name()
                ))
                .with_detail(e.to_string())
            })?;
            part.push(typed);
        }
    }
    let columns: Vec<ArrayRef> = parts
        .iter()
        .zip(added.fields())
        .map(|(part, field)| {
            if part.is_empty() {
                return Ok(arrow_array::new_empty_array(field.data_type()));
            }
            let refs: Vec<&dyn arrow_array::Array> = part.iter().map(AsRef::as_ref).collect();
            arrow_select::concat::concat(&refs).map_err(arrow_problem)
        })
        .collect::<Result<_, Diagnostic>>()?;
    let added = RecordBatch::try_new(added.clone(), columns).map_err(arrow_problem)?;
    Ok((found, added))
}
