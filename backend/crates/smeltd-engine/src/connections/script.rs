//! Running a SQL script on a database for the `sql` workflow task: any
//! number of statements, inside one transaction when asked.

use datafusion::sql::sqlparser::dialect::{
    BigQueryDialect, ClickHouseDialect, Dialect as SqlDialect, PostgreSqlDialect, SnowflakeDialect,
};
use datafusion::sql::sqlparser::tokenizer::{Location, Token, Tokenizer};
use smeltd_core::Diagnostic;
use sqlx::AssertSqlSafe;

use super::database::{Database, Pool};
use super::probe::{bigquery_failed, clickhouse_failed, connect_or, snowflake_failed};
use super::sqlserver::SqlServerClient;
use super::{bigquery, clickhouse, snowflake};

impl Database {
    /// Runs `script` (statements separated by `;`) and returns how many
    /// rows its statements changed in total. With `transaction` the whole
    /// script is one transaction: a failing statement leaves the database
    /// as it was. Without it each statement is kept as soon as it ran.
    ///
    /// # Errors
    /// The database can't be reached, or refuses a statement or the
    /// commit.
    pub async fn run_script(&self, script: &str, transaction: bool) -> Result<u64, Diagnostic> {
        let connect = |e: &dyn std::fmt::Display| self.fail("Could not connect to the database", e);
        let failed = |e: &dyn std::fmt::Display| self.fail("The database refused the SQL", e);
        let fail = |e: &sqlx::Error| connect_or(e, connect, failed);
        /// The script on one of the sqlx pools, in a transaction or not.
        macro_rules! run {
            ($pool:expr) => {{
                let sql = || sqlx::raw_sql(AssertSqlSafe(script.to_owned()));
                if transaction {
                    let mut tx = $pool.begin().await.map_err(|e| fail(&e))?;
                    let done = sql().execute(&mut *tx).await.map_err(|e| fail(&e))?;
                    tx.commit().await.map_err(|e| fail(&e))?;
                    done.rows_affected()
                } else {
                    sql()
                        .execute($pool)
                        .await
                        .map_err(|e| fail(&e))?
                        .rows_affected()
                }
            }};
        }
        Ok(match &self.pool {
            // One simple query of many statements is one implicit
            // transaction on PostgreSQL, so without ours they go one by one.
            Pool::Postgres(p) if !transaction => {
                let mut total = 0;
                for statement in statements(script) {
                    let sql = sqlx::raw_sql(AssertSqlSafe(statement.to_owned()));
                    total += sql.execute(p).await.map_err(|e| fail(&e))?.rows_affected();
                }
                total
            }
            Pool::Postgres(p) => run!(p),
            Pool::Mysql(p) => run!(p),
            Pool::Sqlite(p) => run!(p),
            Pool::Sqlserver(p) => {
                let mut conn = p.get().await.map_err(|e| connect(&e))?;
                mssql_script(&mut conn, script, transaction)
                    .await
                    .map_err(|e| failed(&e))?
            }
            // No transactions there: `transaction` changes nothing, each
            // statement is kept as soon as it ran.
            Pool::Clickhouse(c) => {
                let mut total = 0;
                for statement in split(&ClickHouseDialect {}, script) {
                    total += clickhouse::execute(c, statement)
                        .await
                        .map_err(|e| clickhouse_failed(&e, connect, failed))?;
                }
                total
            }
            // Same for Snowflake, whose SQL API runs one statement a
            // request.
            Pool::Snowflake(c) => {
                let mut total = 0;
                for statement in split(&SnowflakeDialect {}, script) {
                    total += snowflake::execute(c, statement)
                        .await
                        .map_err(|e| snowflake_failed(&e, connect, failed))?;
                }
                total
            }
            // And for BigQuery, which answers a script with its last
            // statement only: one by one, the changed rows add up.
            Pool::Bigquery(c) => {
                let mut total = 0;
                for statement in split(&BigQueryDialect {}, script) {
                    total += bigquery::execute(c, statement)
                        .await
                        .map_err(|e| bigquery_failed(&e, connect, failed))?;
                }
                total
            }
        })
    }
}

/// Runs `script` on one SQL Server connection, between `BEGIN` and
/// `COMMIT TRANSACTION` when `transaction`. On failure the transaction is
/// rolled back before the connection goes back to the pool.
///
/// # Errors
/// The server refuses a statement or the commit.
async fn mssql_script(
    conn: &mut SqlServerClient,
    script: &str,
    transaction: bool,
) -> Result<u64, tiberius::error::Error> {
    if !transaction {
        return Ok(conn.execute(script, &[]).await?.total());
    }
    simple(conn, "SET XACT_ABORT ON; BEGIN TRANSACTION").await?;
    match conn.execute(script, &[]).await {
        Ok(done) => {
            simple(conn, "COMMIT TRANSACTION").await?;
            Ok(done.total())
        }
        Err(e) => {
            let _ = simple(conn, "IF @@TRANCOUNT > 0 ROLLBACK TRANSACTION").await;
            Err(e)
        }
    }
}

/// Runs `sql`, which returns no rows, on a SQL Server connection.
///
/// # Errors
/// The server refuses it.
async fn simple(conn: &mut SqlServerClient, sql: &str) -> Result<(), tiberius::error::Error> {
    conn.simple_query(sql).await?.into_results().await.map(drop)
}

/// Splits a PostgreSQL `script` into its statements at the `;` outside
/// strings, quoted names, dollar quotes and comments (the tokenizer of
/// `sqlparser` knows them all). Pieces holding only blanks and comments
/// are dropped. A script the tokenizer can't read stays whole, so the
/// server reports what is wrong with it.
fn statements(script: &str) -> Vec<&str> {
    split(&PostgreSqlDialect {}, script)
}

/// Splits `script` into its statements as [`statements`] does, reading
/// strings, quoted names and comments the way `dialect` writes them.
pub(crate) fn split<'s>(dialect: &dyn SqlDialect, script: &'s str) -> Vec<&'s str> {
    let Ok(tokens) = Tokenizer::new(dialect, script).tokenize_with_location() else {
        return vec![script];
    };
    let mut out = Vec::new();
    let (mut start, mut filled) = (0, false);
    for t in tokens {
        match t.token {
            Token::SemiColon => {
                let end = offset(script, t.span.start);
                if filled {
                    out.push(&script[start..end]);
                }
                (start, filled) = (end + 1, false);
            }
            Token::Whitespace(_) | Token::EOF => {}
            _ => filled = true,
        }
    }
    if filled {
        out.push(&script[start..]);
    }
    out
}

/// Byte offset in `text` of `at` (line and column count from 1, in
/// characters).
pub(crate) fn offset(text: &str, at: Location) -> usize {
    let line = usize::try_from(at.line)
        .unwrap_or(usize::MAX)
        .saturating_sub(1);
    let column = usize::try_from(at.column)
        .unwrap_or(usize::MAX)
        .saturating_sub(1);
    let line_start = match line {
        0 => 0,
        n => text
            .match_indices('\n')
            .nth(n - 1)
            .map_or(text.len(), |(i, _)| i + 1),
    };
    text[line_start..]
        .char_indices()
        .nth(column)
        .map_or(text.len(), |(i, _)| line_start + i)
}

#[cfg(test)]
mod tests {
    use super::{BigQueryDialect, ClickHouseDialect, SnowflakeDialect, split, statements};

    /// `;` inside strings, quoted names, dollar quotes and comments
    /// doesn't split; blank pieces are dropped; multi-byte text and
    /// later lines keep their offsets.
    #[test]
    fn splits_at_top_level_semicolons() {
        let s = "INSERT INTO t VALUES ('a;b');\n-- x; y\nSELECT \"c;d\"; ;\n\
                 DO $$ BEGIN PERFORM 1; END $$;\n  SELECT 'é;' ";
        assert_eq!(
            statements(s),
            [
                "INSERT INTO t VALUES ('a;b')",
                "\n-- x; y\nSELECT \"c;d\"",
                "\nDO $$ BEGIN PERFORM 1; END $$",
                "\n  SELECT 'é;' "
            ]
        );
        assert!(statements(" ; -- only\n").is_empty());
        assert_eq!(statements("SELECT 'open"), ["SELECT 'open"]);
        assert_eq!(statements("VACUUM"), ["VACUUM"]);
    }

    /// ClickHouse scripts split outside its backtick names and strings.
    #[test]
    fn splits_clickhouse() {
        let s = "INSERT INTO `a;b` VALUES ('x;y');\nSELECT 1;";
        assert_eq!(
            split(&ClickHouseDialect {}, s),
            ["INSERT INTO `a;b` VALUES ('x;y')", "\nSELECT 1"]
        );
    }

    /// Snowflake scripts split outside its strings, quoted names and
    /// `$$` strings.
    #[test]
    fn splits_snowflake() {
        let s = "INSERT INTO \"a;b\" VALUES ('x;y', $$p;q$$);\nSELECT 1;";
        assert_eq!(
            split(&SnowflakeDialect {}, s),
            ["INSERT INTO \"a;b\" VALUES ('x;y', $$p;q$$)", "\nSELECT 1"]
        );
    }

    /// BigQuery scripts split outside its backtick names, strings and
    /// triple-quoted strings.
    #[test]
    fn splits_bigquery() {
        let s = "INSERT INTO `a;b` VALUES ('x;y', \"\"\"p;q\"\"\");\nSELECT 1;";
        assert_eq!(
            split(&BigQueryDialect {}, s),
            [
                "INSERT INTO `a;b` VALUES ('x;y', \"\"\"p;q\"\"\")",
                "\nSELECT 1"
            ]
        );
    }
}
