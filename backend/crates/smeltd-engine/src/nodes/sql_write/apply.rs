//! Running a keyed node (`upsert`, `update`, `delete`) on MySQL, MariaDB,
//! SQLite, SQL Server, ClickHouse, Snowflake or BigQuery: one transaction
//! (none on ClickHouse, Snowflake and BigQuery),
//! every record staged through inserts, then applied by the statements of
//! [`Statements`].

use std::sync::Arc;

use arrow_array::{ArrayRef, Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use smeltd_core::Diagnostic;

use super::keyed::{SEQ, Statements};
use super::{Conn, InsertCache, Table, column_type};
use crate::connections::Database;
use crate::nodes::plan_cache::PlanCache;
use crate::nodes::postgres::copy::same_columns;
use crate::nodes::postgres::feed::Picks;
use crate::nodes::postgres::keyed::{Action, Keyed, Missing, no_missing, nothing_to_update};
use crate::nodes::postgres::plan::Plan;
use crate::pipeline::NodeIo;

/// Applies every incoming record to the table of `db` in one transaction,
/// committed when the input ends and undone on any failure.
///
/// # Errors
/// The database can't be reached or refuses a statement, a field or
/// column doesn't bind, a rejected record has no error link, nothing to
/// update, or keys matching no row with `missing: fail`.
pub(crate) async fn apply_keyed(
    c: &Keyed,
    picks: &Picks,
    db: &Database,
    io: &mut NodeIo,
) -> Result<(), Diagnostic> {
    let table = Table::new(c.schema.as_deref(), &c.table_name);
    let mut conn = Conn::begin(db, &table, "Writing to table").await?;
    match apply_all(c, picks, &table, &mut conn, io).await {
        Ok(()) => conn.commit(&table).await,
        Err(e) => {
            conn.rollback().await;
            Err(e)
        }
    }
}

/// The work inside the transaction on `conn`: stage batch by batch
/// (sending staged records on and rejected ones down the error link),
/// then keep the last record per key and apply the action.
///
/// # Errors
/// As [`apply_keyed`].
async fn apply_all(
    c: &Keyed,
    picks: &Picks,
    table: &Table,
    conn: &mut Conn,
    io: &mut NodeIo,
) -> Result<(), Diagnostic> {
    let dialect = conn.dialect();
    let target = dialect.table(table.schema.as_deref(), &table.name);
    let columns = conn.columns(table).await?;
    let stage = conn.temp("smeltd_stage", table);
    let last = conn.temp("smeltd_last", table);
    let mut plans: PlanCache<Plan> = PlanCache::default();
    let mut inserts = InsertCache::default();
    let mut run: Option<Run> = None;
    let mut seq: i64 = 0;
    let mut forward = true;
    while let Some(batch) = io.input.recv().await {
        let plan = plans.get(batch.schema_ref(), |s| {
            Plan::with_types(
                &picks.for_schema(s),
                &columns,
                &table.label,
                s,
                &|col, f| column_type(dialect, col, f),
            )
        })?;
        let converted = plan.apply(&batch)?;
        io.output.reject(&batch, &converted.rejected).await?;
        if converted.out.num_rows() == 0 {
            continue;
        }
        let staged = match &run {
            Some(r) => {
                same_columns(&r.names, plan.column_names())?;
                &r.staged
            }
            None => {
                &run.insert(Run::start(c, conn, table, &target, plan, [&stage, &last]).await?)
                    .staged
            }
        };
        let numbered = with_seq(&converted.out, &mut seq)?;
        conn.insert(&stage, staged, &numbered, &mut inserts).await?;
        if forward {
            forward = io.output.send(converted.passed).await;
        }
    }
    let Some(Run { statements: s, .. }) = run else {
        return Ok(());
    };
    conn.run(&s.keep_last(), table, "Writing to table").await?;
    if let Action::Update(Missing::Fail) | Action::Delete(Missing::Fail) = c.action {
        let missing = conn.count(&s.missing(), table).await?;
        no_missing(missing, &table.label)?;
    }
    for sql in s.apply(c.action) {
        conn.run(&sql, table, "Writing to table").await?;
    }
    for sql in s.drop_temps() {
        conn.run(&sql, table, "Writing to table").await?;
    }
    Ok(())
}

/// The written columns of a run, fixed by its first batch.
struct Run {
    /// Columns written, keys first.
    names: Vec<String>,
    /// The stage's columns: `names` and the arrival number.
    staged: Vec<String>,
    /// The statements for `names`.
    statements: Statements,
}

impl Run {
    /// Fixes the columns of the run from the `plan` of its first batch
    /// and makes the temporary tables `temps` (stage, then last).
    ///
    /// # Errors
    /// Nothing to update, or the database refusing a table.
    async fn start(
        c: &Keyed,
        conn: &mut Conn,
        table: &Table,
        target: &str,
        plan: &Plan,
        temps: [&Table; 2],
    ) -> Result<Self, Diagnostic> {
        let names: Vec<String> = plan.column_names().map(str::to_owned).collect();
        let [stage, last] = temps;
        let statements = Statements::new(conn.dialect(), target, &names, c.keys.len(), stage, last);
        if matches!(c.action, Action::Update(_)) && statements.rest().is_empty() {
            return Err(nothing_to_update());
        }
        for sql in statements.create_temps() {
            conn.run(&sql, table, "Writing to table").await?;
        }
        let mut staged = names.clone();
        staged.push(SEQ.to_owned());
        Ok(Self {
            names,
            staged,
            statements,
        })
    }
}

/// `batch` with the arrival number of each record added as a last column,
/// counting on from `seq`.
///
/// # Errors
/// Only on a bug: the column fits the batch.
fn with_seq(batch: &RecordBatch, seq: &mut i64) -> Result<RecordBatch, Diagnostic> {
    let start = *seq;
    let n = i64::try_from(batch.num_rows()).unwrap_or(i64::MAX);
    *seq = start.saturating_add(n);
    let mut fields: Vec<Arc<Field>> = batch.schema().fields().iter().cloned().collect();
    fields.push(Arc::new(Field::new(SEQ, DataType::Int64, false)));
    let mut cols: Vec<ArrayRef> = batch.columns().to_vec();
    cols.push(Arc::new(Int64Array::from_iter_values(start..*seq)));
    RecordBatch::try_new(Arc::new(Schema::new(fields)), cols)
        .map_err(|e| Diagnostic::error(format!("Records can't be numbered: {e}")))
}
