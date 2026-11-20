//! Running `database_lookup`: one connection per copy, a temporary key
//! table on it, and per batch one bulk copy of the keys plus one query
//! matching them to the table's rows. Databases other than PostgreSQL go
//! through [`sql`] instead.

use std::sync::Arc;

use arrow_array::{ArrayRef, Int32Array, RecordBatch, UInt32Array};
use arrow_schema::SchemaRef;
use bytes::BytesMut;
use futures_util::TryStreamExt as _;
use smeltd_core::{Diagnostic, KeyPath};
use sqlx::postgres::{PgConnection, PgStatement};
use sqlx::{AssertSqlSafe, Executor as _, Row as _, SqlSafeStr as _, Statement as _};

use super::bind::{Bound, ROW, at, bind, column, kept_rows, pick, several};
use super::{Checked, Missing, Multiple, sql};
use crate::connections::{Database, Pool};
use crate::nodes::db_source::{Source, connect_failed, not_read};
use crate::nodes::file_read::arrow_problem;
use crate::nodes::plan_cache::PlanCache;
use crate::nodes::postgres::columns::Columns;
use crate::nodes::postgres::copy::{
    TRAILER, copy_sql, encode_problem, failed, header, table_columns,
};
use crate::nodes::postgres::fields::FieldColumn;
use crate::nodes::postgres::plan::TableColumn;
use crate::nodes::postgres::{Kind, close, quote};
use crate::pipeline::{Node, NodeFuture, NodeIo, Rejection};

/// Name of the temporary key table (one per connection).
const STAGE: &str = "smeltd_keys";

/// Runnable `database_lookup`.
pub(super) struct Lookup {
    /// Checked config.
    config: Checked,
}

/// What one connection holds for the whole run.
struct Session {
    /// The connection.
    conn: PgConnection,
    /// Columns of the table, for binding the keys.
    table: Vec<TableColumn>,
    /// The prepared matching query.
    statement: PgStatement,
    /// Builders of the added fields.
    values: Columns,
    /// Copy data of the batch being looked up.
    buf: BytesMut,
    /// Plan per set of incoming fields.
    plans: PlanCache<Bound>,
}

impl Lookup {
    /// A lookup for a checked config.
    pub(super) fn new(config: Checked) -> Self {
        Self { config }
    }

    /// Checks the columns, creates the key table and prepares the query
    /// on `conn`, closing it on failure.
    ///
    /// # Errors
    /// A column is missing or of a type that can't be read, or the
    /// database refuses a statement.
    async fn open(&self, mut conn: PgConnection) -> Result<Session, Diagnostic> {
        match self.prepare(&mut conn).await {
            Ok((table, statement, values)) => Ok(Session {
                conn,
                table,
                statement,
                values,
                buf: BytesMut::with_capacity(1 << 16),
                plans: PlanCache::default(),
            }),
            Err(d) => {
                close(conn).await;
                Err(d)
            }
        }
    }

    /// The body of [`Self::open`] once connected.
    ///
    /// # Errors
    /// As [`Self::open`].
    async fn prepare(
        &self,
        conn: &mut PgConnection,
    ) -> Result<(Vec<TableColumn>, PgStatement, Columns), Diagnostic> {
        let c = &self.config;
        let table = table_columns(conn, &c.table).await?;
        let keys: Vec<String> = c.keys.iter().map(|k| quote(k.column())).collect();
        for (i, k) in c.keys.iter().enumerate() {
            column(&table, k.column(), &c.table.name, &at("keys", i))?;
        }
        let mut select = Vec::with_capacity(c.values.len());
        let mut order = vec![format!("k.{}", quote(ROW))];
        for (i, v) in c.values.iter().enumerate() {
            let col = column(&table, &v.column, &c.table.name, &at("values", i))?;
            let kind = Kind::of(&col.type_name).ok_or_else(|| {
                Diagnostic::error(format!(
                    "Column \"{}\" has the type {}, which can't be read.",
                    v.column,
                    col.type_name.to_lowercase()
                ))
                .at_path(at("values", i))
            })?;
            let q = quote(&v.column);
            select.push(format!("t.{q} AS {}", quote(v.name())));
            // json has no ordering of its own.
            order.push(if kind == Kind::Json {
                format!("t.{q}::text")
            } else {
                format!("t.{q}")
            });
        }
        let refused = |e: sqlx::Error| failed(&c.table, "Looking up in table", &e);
        let create = format!(
            "CREATE TEMPORARY TABLE {stage} AS SELECT {cols} FROM {t} WITH NO DATA; \
             ALTER TABLE {stage} ADD COLUMN {row} int4",
            stage = quote(STAGE),
            cols = keys.join(", "),
            t = c.table.sql,
            row = quote(ROW),
        );
        sqlx::raw_sql(AssertSqlSafe(create))
            .execute(&mut *conn)
            .await
            .map_err(refused)?;
        let on: Vec<String> = keys.iter().map(|k| format!("t.{k} = k.{k}")).collect();
        let sql = format!(
            "SELECT {}, k.{} FROM {} AS k JOIN {} AS t ON {} ORDER BY {}",
            select.join(", "),
            quote(ROW),
            quote(STAGE),
            c.table.sql,
            on.join(" AND "),
            order.join(", ")
        );
        let statement = conn
            .prepare(AssertSqlSafe(sql).into_sql_str())
            .await
            .map_err(refused)?;
        let values = Columns::new(
            &statement.columns()[..c.values.len()],
            &KeyPath::root().key("values"),
        )?;
        Ok((table, statement, values))
    }

    /// Looks up the records of `batch` and sends them on. Returns `false`
    /// once nothing downstream listens.
    ///
    /// # Errors
    /// A key field that doesn't bind, a rejection without an error link,
    /// several rows with `multiple: fail`, or the database refusing.
    async fn lookup(
        &self,
        s: &mut Session,
        io: &mut NodeIo,
        batch: RecordBatch,
    ) -> Result<bool, Diagnostic> {
        let c = &self.config;
        let Session {
            conn,
            table,
            statement,
            values,
            buf,
            plans,
        } = s;
        let bound = plans.get(batch.schema_ref(), |schema| {
            bind(c, table, values.schema(), schema)
        })?;
        let converted = bound.plan.apply(&batch)?;
        io.output.reject(&batch, &converted.rejected).await?;
        let kept = kept_rows(batch.num_rows(), &converted.rejected);
        if kept.is_empty() {
            return Ok(true);
        }
        let mut columns = converted.out.columns().to_vec();
        columns.push(Arc::new(Int32Array::from_iter_values(
            (0_i32..).take(kept.len()),
        )));
        let staged = RecordBatch::try_new(bound.staged.clone(), columns).map_err(arrow_problem)?;
        buf.clear();
        header(buf);
        bound
            .encoder
            .write_batch(&staged, buf)
            .map_err(encode_problem)?;
        buf.extend_from_slice(&TRAILER);
        let refused = |e: sqlx::Error| failed(&c.table, "Looking up in table", &e);
        sqlx::raw_sql(AssertSqlSafe(format!("TRUNCATE {}", quote(STAGE))))
            .execute(&mut *conn)
            .await
            .map_err(refused)?;
        let names = c.keys.iter().map(FieldColumn::column).chain([ROW]);
        let mut copy = conn
            .copy_in_raw(&copy_sql(&quote(STAGE), names))
            .await
            .map_err(refused)?;
        copy.send(&buf[..]).await.map_err(refused)?;
        copy.finish().await.map_err(refused)?;
        let mut found: Vec<Option<u32>> = vec![None; kept.len()];
        let mut got = 0_u32;
        let mut rows = statement.query().fetch(&mut *conn);
        while let Some(row) = rows.try_next().await.map_err(refused)? {
            let place: i32 = row.try_get(c.values.len()).map_err(refused)?;
            let slot = &mut found[usize::try_from(place).unwrap_or_default()];
            if slot.is_some() {
                if c.multiple == Multiple::Fail {
                    return Err(several(c, kept[usize::try_from(place).unwrap_or_default()]));
                }
                continue;
            }
            values.push(&row, u64::from(got) + 1)?;
            *slot = Some(got);
            got += 1;
        }
        drop(rows);
        let added = values.finish()?;
        send(c, io, &batch, &kept, &found, &added, &bound.out).await
    }

    /// Looks up every batch on PostgreSQL connection `conn`, then closes it.
    ///
    /// # Errors
    /// As [`Self::open`] and [`Self::lookup`].
    async fn run_on(&self, conn: PgConnection, io: &mut NodeIo) -> Result<(), Diagnostic> {
        let mut s = self.open(conn).await?;
        let done = async {
            while let Some(batch) = io.input.recv().await {
                if !self.lookup(&mut s, io, batch).await? {
                    break;
                }
            }
            Ok(())
        }
        .await;
        close(s.conn).await;
        done
    }

    /// Looks up in the database of a connection: PostgreSQL by bulk copy,
    /// the others through `Conn::insert` (a bulk load on SQL Server when
    /// the keys fit, insert statements otherwise).
    ///
    /// # Errors
    /// As [`Self::run_on`], or the database can't be reached.
    async fn run_in(&self, db: &Database, io: &mut NodeIo) -> Result<(), Diagnostic> {
        let Pool::Postgres(pool) = &db.pool else {
            return sql::run(&self.config, db, io).await;
        };
        let conn = pool.acquire().await.map_err(|e| connect_failed(db, e))?;
        self.run_on(conn.detach(), io).await
    }
}

/// Sends on the looked-up records of `batch` (`kept` rows; `found` gives
/// each one's row of `added`, if any), as `missing` of `c` says.
///
/// # Errors
/// A `not_found` rejection without an error link.
pub(super) async fn send(
    c: &Checked,
    io: &mut NodeIo,
    batch: &RecordBatch,
    kept: &[u32],
    found: &[Option<u32>],
    added: &RecordBatch,
    out: &SchemaRef,
) -> Result<bool, Diagnostic> {
    let mut rows = Vec::with_capacity(kept.len());
    let mut picks = Vec::with_capacity(kept.len());
    let mut lost = Vec::new();
    for (&row, f) in kept.iter().zip(found) {
        match (f, c.missing) {
            (Some(_), _) | (None, Missing::Keep) => {
                rows.push(row);
                picks.push(*f);
            }
            (None, Missing::Drop) => {}
            (None, Missing::Reject) => lost.push(Rejection::new(
                row as usize,
                "not_found",
                format!("No row of table \"{}\" matches the key.", c.table.name),
            )),
        }
    }
    io.output.reject(batch, &lost).await?;
    if rows.is_empty() {
        return Ok(true);
    }
    let mut columns: Vec<ArrayRef> = if rows.len() == batch.num_rows() {
        batch.columns().to_vec()
    } else {
        pick(batch.columns(), &UInt32Array::from(rows))?
    };
    if added.num_rows() == picks.len() {
        // Every record sent found a row, in order: nothing to rearrange.
        columns.extend(added.columns().iter().cloned());
    } else {
        columns.extend(pick(added.columns(), &UInt32Array::from(picks))?);
    }
    let out = RecordBatch::try_new(out.clone(), columns).map_err(arrow_problem)?;
    Ok(io.output.send(out).await)
}

impl Node for Lookup {
    /// Connects, looks up every batch, and lets the connection go.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            match &self.config.source {
                Source::Login(server) => {
                    let conn = server.connect().await?;
                    self.run_on(conn, &mut io).await
                }
                Source::Connection(c) => {
                    let db = Database::open(c)?;
                    let done = self.run_in(&db, &mut io).await;
                    db.close().await;
                    done
                }
                Source::Named(name) => Err(not_read(name)),
            }
        })
    }
}
