//! `columns_exist_in_a_table` task: succeeds only when every named column
//! exists in a database table.
//!
//! ```yaml
//! - id: has_cols
//!   type: columns_exist_in_a_table
//!   connection: shop
//!   schema: public
//!   table: orders
//!   columns: [id, total, created_at]
//! ```

use std::collections::HashSet;

use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};
use sqlx::{AssertSqlSafe, Column as _, Executor as _, SqlSafeStr as _, Statement as _};

use super::database::{check_connection, open};
use super::handed_on;
use crate::connections::{ConnectionRef, Pool};
use crate::dialect::Dialect;
use crate::nodes::postgres::not_blank;
use crate::registry::{Category, TaskSpec};
use crate::workflow::{Task, TaskContext, TaskFuture};

/// `columns_exist_in_a_table`: verifies that specified columns exist in a table.
pub struct ColumnsExistInTable;

/// Config of [`ColumnsExistInTable`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ColumnsExistInTableConfig {
    /// Database connection (`connections/<name>.yaml`).
    pub connection: ConnectionRef,
    /// Optional schema qualifying `table`.
    #[serde(default)]
    pub schema: Option<String>,
    /// Target table name.
    pub table: String,
    /// Column names that must all exist in `table`.
    pub columns: Vec<String>,
    /// Match column names case-sensitively (default `false`).
    #[serde(default)]
    pub case_sensitive: bool,
}

impl TaskSpec for ColumnsExistInTable {
    const TYPE: &'static str = "columns_exist_in_a_table";
    const CATEGORY: Category = Category::Conditions;
    const ICON: &'static str = "columns-3";
    type Config = ColumnsExistInTableConfig;
    const DESCRIPTION: &'static str =
        "Succeeds only when all named columns exist in a database table.";
    const EXAMPLE: &'static str = r#"- id: has_cols
  type: columns_exist_in_a_table
  connection: shop
  table: orders
  columns: [id, total]
"#;

    /// Validates connection, table, and column list.
    fn build(c: Self::Config) -> Result<Box<dyn Task>, Diagnostic> {
        check_connection(&c.connection)?;
        if let Some(ref s) = c.schema {
            not_blank("schema", s)?;
        }
        not_blank("table", &c.table)?;
        if c.columns.is_empty() {
            return Err(
                Diagnostic::error("\"columns\" needs at least one column name.")
                    .at_path(KeyPath::root().key("columns")),
            );
        }
        let mut seen = HashSet::with_capacity(c.columns.len());
        for (i, col) in c.columns.iter().enumerate() {
            if col.trim().is_empty() {
                return Err(Diagnostic::error("Column name can't be empty.")
                    .at_path(KeyPath::root().key("columns").index(i)));
            }
            if !seen.insert(col.as_str()) {
                return Err(
                    Diagnostic::error(format!("Column \"{col}\" is listed twice."))
                        .at_path(KeyPath::root().key("columns").index(i)),
                );
            }
        }
        Ok(Box::new(Checker(c)))
    }
}

/// Runnable [`ColumnsExistInTable`].
struct Checker(ColumnsExistInTableConfig);

impl Task for Checker {
    /// Inspects `table` columns and succeeds only when every requested column is present.
    fn run(&self, cx: TaskContext) -> TaskFuture {
        let conn_ref = self.0.connection.clone();
        let schema = self.0.schema.clone();
        let table = self.0.table.clone();
        let wanted = self.0.columns.clone();
        let case_sensitive = self.0.case_sensitive;

        Box::pin(async move {
            let db = open(&conn_ref)?;
            let actual = list_columns(&db, schema.as_deref(), &table).await;
            db.close().await;
            let actual = actual?;

            for col in &wanted {
                let found = if case_sensitive {
                    actual.iter().any(|c| c == col)
                } else {
                    actual.iter().any(|c| c.eq_ignore_ascii_case(col))
                };
                if !found {
                    return Err(Diagnostic::error(format!(
                        "Column \"{col}\" does not exist in table \"{table}\"."
                    )));
                }
            }
            Ok(handed_on(&cx))
        })
    }
}

/// Lists column names of `table` across PostgreSQL, MySQL/MariaDB, and SQLite.
async fn list_columns(
    db: &crate::connections::Database,
    schema: Option<&str>,
    table: &str,
) -> Result<Vec<String>, Diagnostic> {
    let quote_tbl = |d: Dialect| match schema {
        Some(s) => format!("{}.{}", d.quote(s), d.quote(table)),
        None => d.quote(table),
    };
    match &db.pool {
        Pool::Postgres(p) => {
            let mut c = p.acquire().await.map_err(|e| {
                Diagnostic::error("Could not connect to database.").with_detail(e.to_string())
            })?;
            let sql = format!("SELECT * FROM {}", quote_tbl(Dialect::Postgres));
            let stmt = (&mut *c)
                .prepare(AssertSqlSafe(sql).into_sql_str())
                .await
                .map_err(|e| {
                    Diagnostic::error(format!("Could not inspect table \"{table}\": {e}"))
                })?;
            Ok(stmt.columns().iter().map(|c| c.name().to_owned()).collect())
        }
        Pool::Mysql(p) => {
            let mut c = p.acquire().await.map_err(|e| {
                Diagnostic::error("Could not connect to database.").with_detail(e.to_string())
            })?;
            let sql = format!("SELECT * FROM {}", quote_tbl(Dialect::Mysql));
            let stmt = (&mut *c)
                .prepare(AssertSqlSafe(sql).into_sql_str())
                .await
                .map_err(|e| {
                    Diagnostic::error(format!("Could not inspect table \"{table}\": {e}"))
                })?;
            Ok(stmt.columns().iter().map(|c| c.name().to_owned()).collect())
        }
        Pool::Sqlite(p) => {
            let mut c = p.acquire().await.map_err(|e| {
                Diagnostic::error("Could not connect to database.").with_detail(e.to_string())
            })?;
            let sql = format!("SELECT * FROM {}", quote_tbl(Dialect::Sqlite));
            let stmt = (&mut *c)
                .prepare(AssertSqlSafe(sql).into_sql_str())
                .await
                .map_err(|e| {
                    Diagnostic::error(format!("Could not inspect table \"{table}\": {e}"))
                })?;
            Ok(stmt.columns().iter().map(|c| c.name().to_owned()).collect())
        }
        _ => Err(Diagnostic::error(format!(
            "columns_exist_in_a_table does not support {} connections yet.",
            db.label
        ))),
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::nodes::testservers::LiteFile;
    use crate::report::RunStatus;
    use crate::tasks::testing::{error, project, run};

    /// Config validation catches blank table and empty columns list.
    #[test]
    fn checks_config() {
        let (_, p) = error::<ColumnsExistInTable>(json!({
            "connection": "db", "table": "", "columns": ["id"]
        }));
        assert_eq!(p, "table");
        let (_, p) = error::<ColumnsExistInTable>(json!({
            "connection": "db", "table": "t", "columns": []
        }));
        assert_eq!(p, "columns");
    }

    /// Succeeds when all columns exist on SQLite and fails when any column is missing.
    #[tokio::test]
    async fn checks_columns_on_sqlite() {
        let lite = LiteFile::new(
            "cols_exist",
            "t",
            "CREATE TABLE orders (id INTEGER, total REAL)",
        )
        .await;
        let conn_yaml = lite.server.connection.to_string();
        let dir = project("cols_exist", &[("shop", conn_yaml)]);

        let ok = run(
            &dir,
            "{ id: t, type: columns_exist_in_a_table, connection: shop, table: orders, columns: [ID, total] }",
        )
        .await;
        assert_eq!(ok.status, RunStatus::Succeeded);

        let missing = run(
            &dir,
            "{ id: t, type: columns_exist_in_a_table, connection: shop, table: orders, columns: [id, nope] }",
        )
        .await;
        assert_eq!(missing.status, RunStatus::Failed);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
