//! Writing to MySQL, MariaDB, SQLite, SQL Server, ClickHouse, Snowflake and
//! BigQuery: one transaction (none on ClickHouse, Snowflake and BigQuery,
//! where each statement
//! is kept as it runs), an optional emptying of the table, and insert statements of
//! many rows (one Arrow stream per batch on ClickHouse).

use smeltd_core::Diagnostic;

use super::Checked;
use crate::connections::Database;
use crate::nodes::plan_cache::PlanCache;
use crate::nodes::postgres::copy::same_columns;
use crate::nodes::postgres::feed::Picks;
use crate::nodes::postgres::plan::Plan;
use crate::nodes::sql_write::{Conn, InsertCache, Table, column_type, empty_sql};
use crate::pipeline::NodeIo;

/// Writes every incoming batch into the table of `db` in one transaction,
/// committed when the input ends and undone on any failure.
///
/// # Errors
/// The database can't be reached or refuses a statement, a field or
/// column doesn't bind, or a rejected record has no error link.
pub(super) async fn write(
    c: &Checked,
    picks: &Picks,
    db: &Database,
    io: &mut NodeIo,
) -> Result<(), Diagnostic> {
    let table = Table::new(c.schema.as_deref(), &c.table_name);
    let mut conn = Conn::begin(db, &table, "Writing to table").await?;
    match write_all(c, picks, &table, &mut conn, io).await {
        Ok(()) => conn.commit(&table).await,
        Err(e) => {
            conn.rollback().await;
            Err(e)
        }
    }
}

/// The work inside the transaction on `conn`: empty the table when asked,
/// then bind, convert and insert batch by batch, sending written records
/// on and rejected ones down the error link.
///
/// # Errors
/// As [`write`].
async fn write_all(
    c: &Checked,
    picks: &Picks,
    table: &Table,
    conn: &mut Conn,
    io: &mut NodeIo,
) -> Result<(), Diagnostic> {
    let dialect = conn.dialect();
    let target = dialect.table(table.schema.as_deref(), &table.name);
    let columns = conn.columns(table).await?;
    if c.truncate {
        conn.run(&empty_sql(dialect, &target), table, "Emptying table")
            .await?;
    }
    let mut plans: PlanCache<Plan> = PlanCache::default();
    let mut inserts = InsertCache::default();
    let mut written: Option<Vec<String>> = None;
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
        let names = match &written {
            Some(names) => {
                same_columns(names, plan.column_names())?;
                names
            }
            None => written.insert(plan.column_names().map(str::to_owned).collect()),
        };
        conn.insert(table, names, &converted.out, &mut inserts)
            .await?;
        if forward {
            forward = io.output.send(converted.passed).await;
        }
    }
    Ok(())
}
