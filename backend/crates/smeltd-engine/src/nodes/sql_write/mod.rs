//! Writing records to databases other than PostgreSQL (MySQL, MariaDB,
//! SQLite, SQL Server, ClickHouse, Snowflake, BigQuery): one open
//! transaction (none on ClickHouse, Snowflake and BigQuery), the columns of a table, and batches bound
//! as statement parameters (sent as Arrow to ClickHouse).
//!
//! PostgreSQL writes go through its binary copy instead (see `postgres`).

mod apply;
mod bigquery;
mod bind;
mod bulk;
#[cfg(test)]
mod bulk_tests;
mod clickhouse;
mod conn;
mod keyed;
#[cfg(test)]
mod keyed_server_tests;
#[cfg(test)]
mod keyed_tests;
mod snowflake;
#[cfg(test)]
mod tests;

use arrow_schema::Field;

pub(crate) use apply::apply_keyed;
pub(crate) use bind::InsertCache;
pub(crate) use bind::{Cols, add_mysql, add_sqlite, bind_sqlserver};
pub(crate) use conn::{Conn, Table};
pub(crate) use keyed::{drop_temp, empty_copy, empty_temp, int_type, literal};

use crate::dialect::Dialect;
use crate::nodes::postgres::plan::{TableColumn, Target};
use crate::types;
use smeltd_core::ValueType;

/// The smeltd type values take on their way into `col` of a `dialect`
/// table, given the incoming `field`. SQLite keeps any value in a column
/// whose declared type it doesn't name, so such a column takes the
/// field's own type. `None` for a column that can't be written.
pub(crate) fn column_type(
    dialect: Dialect,
    col: &TableColumn,
    field: &Field,
) -> Option<(ValueType, Target)> {
    let ty = dialect.value_type(&col.type_name).or_else(|| {
        (dialect == Dialect::Sqlite).then(|| types::value_type(field).unwrap_or(ValueType::String))
    })?;
    Some((ty, Target::Same))
}

/// The statement emptying `table` inside a transaction. MySQL's
/// `TRUNCATE` commits on its own, so it and SQLite (which has none)
/// delete every row instead.
pub(crate) fn empty_sql(dialect: Dialect, table: &str) -> String {
    match dialect {
        Dialect::Sqlserver
        | Dialect::Postgres
        | Dialect::Clickhouse
        | Dialect::Snowflake
        | Dialect::Bigquery => format!("TRUNCATE TABLE {table}"),
        Dialect::Mysql | Dialect::Sqlite => format!("DELETE FROM {table}"),
    }
}
