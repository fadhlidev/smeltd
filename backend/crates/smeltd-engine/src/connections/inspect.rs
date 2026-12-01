//! Questions workflow tasks ask a database: whether a table is there and
//! how many rows a table or query has.

use smeltd_core::Diagnostic;
use sqlx::AssertSqlSafe;

use super::database::{Database, Pool};
use super::probe::{
    DEADLOCK_RERUNS, bigquery_failed, clickhouse_failed, connect_or, rerunnable, snowflake_failed,
};
use super::sqlserver::SqlServerClient;
use super::{bigquery, clickhouse, snowflake};
use crate::dialect::Dialect;

/// The query counting tables or views named by parameter 1 in the schema
/// named by parameter 2 (the connection's current schema when null).
pub(super) fn exists_sql(dialect: Dialect) -> &'static str {
    match dialect {
        Dialect::Postgres => {
            "SELECT COUNT(*) FROM information_schema.tables \
             WHERE table_name::text = $1 AND table_schema::text = COALESCE($2, current_schema())"
        }
        Dialect::Mysql => {
            "SELECT COUNT(*) FROM information_schema.tables \
             WHERE table_name = ? AND table_schema = COALESCE(?, DATABASE())"
        }
        Dialect::Sqlite => {
            "SELECT COUNT(*) FROM pragma_table_list \
             WHERE name = ? AND schema = COALESCE(?, 'main')"
        }
        Dialect::Sqlserver => {
            "SELECT COUNT_BIG(*) FROM INFORMATION_SCHEMA.TABLES \
             WHERE TABLE_NAME = @P1 AND TABLE_SCHEMA = COALESCE(@P2, SCHEMA_NAME())"
        }
        Dialect::Clickhouse => {
            "SELECT toInt64(count()) FROM system.tables WHERE name = {p1:String} \
             AND database = coalesce({p2:Nullable(String)}, currentDatabase())"
        }
        Dialect::Snowflake => {
            "SELECT COUNT(*) FROM information_schema.tables \
             WHERE table_name = ? AND table_schema = COALESCE(?, current_schema())"
        }
        // Tables are looked up through BigQuery's API (see
        // `Database::table_exists`), which every server answers; this is
        // the same question in SQL for the connection's dataset.
        Dialect::Bigquery => {
            "SELECT COUNT(*) FROM INFORMATION_SCHEMA.TABLES \
             WHERE table_name = ? AND table_schema = COALESCE(?, table_schema)"
        }
    }
}

/// The query counting the rows of `sql` (a trailing `;` is dropped).
pub(super) fn count_sql(dialect: Dialect, sql: &str) -> String {
    let sql = sql.trim_end().trim_end_matches(';');
    format!("SELECT {} FROM ({sql}) smeltd_rows", count(dialect))
}

/// The query counting the rows of `table` in `schema` (when given).
pub(super) fn count_table_sql(dialect: Dialect, schema: Option<&str>, table: &str) -> String {
    format!(
        "SELECT {} FROM {}",
        count(dialect),
        dialect.table(schema, table)
    )
}

/// Row count giving a 64-bit number: SQL Server's `COUNT` stops at 32 bits.
fn count(dialect: Dialect) -> &'static str {
    match dialect {
        Dialect::Sqlserver => "COUNT_BIG(*)",
        // `count()` is unsigned there; signed reads as everywhere else.
        Dialect::Clickhouse => "toInt64(count())",
        _ => "COUNT(*)",
    }
}

impl Database {
    /// Whether table or view `table` is in `schema` (the connection's
    /// current one when `None`). Names are compared as the database stores
    /// them.
    ///
    /// # Errors
    /// The database can't be reached or refuses the query.
    pub async fn table_exists(
        &self,
        schema: Option<&str>,
        table: &str,
    ) -> Result<bool, Diagnostic> {
        if let Pool::Bigquery(c) = &self.pool {
            return c
                .table(schema, table)
                .await
                .map(|t| t.is_some())
                .map_err(|e| {
                    bigquery_failed(
                        &e,
                        |e| self.fail("Could not connect to the database", e),
                        |e| self.fail("The database refused the query", e),
                    )
                });
        }
        let binds = [Some(table.to_owned()), schema.map(str::to_owned)];
        Ok(self.scalar(exists_sql(self.dialect), &binds).await? > 0)
    }

    /// How many rows `table` (in `schema`, when given) has.
    ///
    /// # Errors
    /// The database can't be reached, or refuses the query (e.g. no such
    /// table).
    pub async fn count_table(&self, schema: Option<&str>, table: &str) -> Result<i64, Diagnostic> {
        let sql = count_table_sql(self.dialect, schema, table);
        self.scalar(&sql, &[]).await
    }

    /// How many rows the query `sql` returns, counted by the database.
    ///
    /// # Errors
    /// The database can't be reached or refuses the query.
    pub async fn count_rows(&self, sql: &str) -> Result<i64, Diagnostic> {
        self.scalar(&count_sql(self.dialect, sql), &[]).await
    }

    /// The single number `sql` returns given `binds` (null reads as 0).
    ///
    /// # Errors
    /// No connection, or the query fails.
    async fn scalar(&self, sql: &str, binds: &[Option<String>]) -> Result<i64, Diagnostic> {
        let connect = |e: &dyn std::fmt::Display| self.fail("Could not connect to the database", e);
        let failed = |e: &dyn std::fmt::Display| self.fail("The database refused the query", e);
        /// The first row's number through sqlx, for any of its pools.
        macro_rules! fetch {
            ($pool:expr) => {{
                let mut q = sqlx::query_scalar::<_, Option<i64>>(AssertSqlSafe(sql.to_owned()));
                for b in binds {
                    q = q.bind(b.clone());
                }
                q.fetch_one($pool)
                    .await
                    .map_err(|e| connect_or(&e, connect, failed))
            }};
        }
        let n = match &self.pool {
            Pool::Postgres(p) => fetch!(p)?,
            Pool::Mysql(p) => fetch!(p)?,
            Pool::Sqlite(p) => fetch!(p)?,
            Pool::Sqlserver(p) => {
                let mut conn = p.get().await.map_err(|e| connect(&e))?;
                // Catalog reads can be chosen as a deadlock victim while
                // another session changes tables; the server asks to rerun.
                let mut left = DEADLOCK_RERUNS;
                loop {
                    match mssql_scalar(&mut conn, sql, binds).await {
                        Err(e) if left > 0 && rerunnable(&e) => left -= 1,
                        done => break done.map_err(|e| failed(&e))?,
                    }
                }
            }
            Pool::Clickhouse(c) => {
                let rows = clickhouse::text_rows(c, sql, binds, 1)
                    .await
                    .map_err(|e| clickhouse_failed(&e, connect, failed))?;
                first_number(&rows).map_err(|e| failed(&e))?
            }
            Pool::Snowflake(c) => {
                let rows = snowflake::text_rows(c, sql, binds, 1)
                    .await
                    .map_err(|e| snowflake_failed(&e, connect, failed))?;
                first_number(&rows).map_err(|e| failed(&e))?
            }
            Pool::Bigquery(c) => {
                let rows = bigquery::text_rows(c, sql, binds, 1)
                    .await
                    .map_err(|e| bigquery_failed(&e, connect, failed))?;
                first_number(&rows).map_err(|e| failed(&e))?
            }
        };
        Ok(n.unwrap_or(0))
    }
}

/// The number in the first value of `rows` (rows read as text), `None`
/// when there is none or it is empty (null).
///
/// # Errors
/// The value isn't a whole number.
fn first_number(rows: &[Vec<String>]) -> Result<Option<i64>, std::num::ParseIntError> {
    match rows.first().and_then(|r| r.first()) {
        None => Ok(None),
        Some(v) if v.is_empty() => Ok(None),
        Some(v) => v.parse::<i64>().map(Some),
    }
}

/// The first row's number of `sql` with `binds` on one SQL Server
/// connection.
///
/// # Errors
/// The server refuses the query or the value isn't a number.
async fn mssql_scalar(
    conn: &mut SqlServerClient,
    sql: &str,
    binds: &[Option<String>],
) -> Result<Option<i64>, tiberius::error::Error> {
    let params: Vec<&dyn tiberius::ToSql> =
        binds.iter().map(|b| b as &dyn tiberius::ToSql).collect();
    let row = conn.query(sql, &params).await?.into_row().await?;
    Ok(match row {
        Some(r) => r.try_get::<i64, _>(0)?,
        None => None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Counting wraps the query, drops a trailing `;`, and uses a 64-bit
    /// count on SQL Server; tables are quoted per dialect.
    #[test]
    fn builds_count_queries() {
        assert_eq!(
            count_sql(Dialect::Postgres, "SELECT * FROM t; "),
            "SELECT COUNT(*) FROM (SELECT * FROM t) smeltd_rows"
        );
        assert_eq!(
            count_table_sql(Dialect::Sqlserver, Some("dbo"), "a]b"),
            "SELECT COUNT_BIG(*) FROM [dbo].[a]]b]"
        );
        assert_eq!(
            count_table_sql(Dialect::Mysql, None, "t"),
            "SELECT COUNT(*) FROM `t`"
        );
        for d in [
            Dialect::Postgres,
            Dialect::Mysql,
            Dialect::Sqlite,
            Dialect::Sqlserver,
        ] {
            assert!(exists_sql(d).contains("COUNT"));
        }
        assert!(exists_sql(Dialect::Clickhouse).contains("{p2:Nullable(String)}"));
        assert_eq!(
            count_table_sql(Dialect::Clickhouse, Some("db"), "t"),
            "SELECT toInt64(count()) FROM `db`.`t`"
        );
    }
}
