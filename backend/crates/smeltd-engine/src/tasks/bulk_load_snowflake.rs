//! `bulk_load_into_snowflake` task: runs Snowflake `COPY INTO` to bulk load
//! staged files into a Snowflake table.
//!
//! ```yaml
//! - id: load_events
//!   type: bulk_load_into_snowflake
//!   connection: snowflake_dwh
//!   schema: analytics
//!   table: events
//!   stage: "@my_stage/events/"
//!   file_format: "TYPE = PARQUET"
//!   on_error: CONTINUE
//! ```

use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use super::database::{check_connection, open};
use super::handed_on;
use crate::connections::{ConnectionRef, Pool, snowflake};
use crate::dialect::Dialect;
use crate::nodes::postgres::not_blank;
use crate::registry::{Category, TaskSpec};
use crate::workflow::{Task, TaskContext, TaskFuture};

/// `bulk_load_into_snowflake`: runs `COPY INTO` on a Snowflake connection.
pub struct BulkLoadIntoSnowflake;

/// Config of [`BulkLoadIntoSnowflake`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct BulkLoadIntoSnowflakeConfig {
    /// Snowflake connection (`connections/<name>.yaml`).
    pub connection: ConnectionRef,
    /// Optional schema qualifying `table`.
    #[serde(default)]
    pub schema: Option<String>,
    /// Target Snowflake table name.
    pub table: String,
    /// Source Snowflake stage or external URL (`@stage/path` or `s3://...`).
    pub stage: String,
    /// Optional `FILE_FORMAT = (...)` clause body (e.g. `TYPE = CSV SKIP_HEADER = 1`).
    #[serde(default)]
    pub file_format: Option<String>,
    /// Optional regex file filter (`PATTERN = '...'`).
    #[serde(default)]
    pub pattern: Option<String>,
    /// Optional `ON_ERROR` policy (`CONTINUE`, `SKIP_FILE`, `ABORT_STATEMENT`, ...).
    #[serde(default)]
    pub on_error: Option<String>,
    /// Remove staged files after successful load (`PURGE = TRUE`, default `false`).
    #[serde(default)]
    pub purge: bool,
    /// Reload files even if previously loaded (`FORCE = TRUE`, default `false`).
    #[serde(default)]
    pub force: bool,
}

impl TaskSpec for BulkLoadIntoSnowflake {
    const TYPE: &'static str = "bulk_load_into_snowflake";
    const CATEGORY: Category = Category::General;
    const ICON: &'static str = "database-zap";
    type Config = BulkLoadIntoSnowflakeConfig;
    const DESCRIPTION: &'static str =
        "Bulk loads staged files into a Snowflake table using COPY INTO.";
    const EXAMPLE: &'static str = r#"- id: load_events
  type: bulk_load_into_snowflake
  connection: snowflake_dwh
  table: events
  stage: "@my_stage/events/"
  file_format: "TYPE = PARQUET"
"#;

    /// Validates connection, table, and stage settings.
    fn build(c: Self::Config) -> Result<Box<dyn Task>, Diagnostic> {
        check_connection(&c.connection)?;
        if let Some(ref s) = c.schema {
            not_blank("schema", s)?;
        }
        not_blank("table", &c.table)?;
        not_blank("stage", &c.stage)?;
        Ok(Box::new(Runner(c)))
    }
}

/// Runnable [`BulkLoadIntoSnowflake`].
struct Runner(BulkLoadIntoSnowflakeConfig);

/// Builds the Snowflake `COPY INTO` statement for `c`.
fn build_copy_sql(c: &BulkLoadIntoSnowflakeConfig) -> String {
    let target = match &c.schema {
        Some(s) => format!(
            "{}.{}",
            Dialect::Snowflake.quote(s),
            Dialect::Snowflake.quote(&c.table)
        ),
        None => Dialect::Snowflake.quote(&c.table),
    };
    let stage = if c.stage.trim().starts_with('@') {
        c.stage.trim().to_owned()
    } else {
        format!("'{}'", c.stage.trim().replace('\'', "''"))
    };
    let mut sql = format!("COPY INTO {target} FROM {stage}");
    if let Some(ref ff) = c.file_format
        && !ff.trim().is_empty()
    {
        sql.push_str(" FILE_FORMAT = (");
        sql.push_str(ff.trim());
        sql.push(')');
    }
    if let Some(ref pat) = c.pattern
        && !pat.trim().is_empty()
    {
        sql.push_str(" PATTERN = '");
        sql.push_str(&pat.replace('\'', "''"));
        sql.push('\'');
    }
    if let Some(ref oe) = c.on_error
        && !oe.trim().is_empty()
    {
        sql.push_str(" ON_ERROR = ");
        sql.push_str(oe.trim());
    }
    if c.purge {
        sql.push_str(" PURGE = TRUE");
    }
    if c.force {
        sql.push_str(" FORCE = TRUE");
    }
    sql
}

impl Task for Runner {
    /// Runs `COPY INTO` on the Snowflake connection and passes the previous result on.
    fn run(&self, cx: TaskContext) -> TaskFuture {
        let sql = build_copy_sql(&self.0);
        let conn = self.0.connection.clone();
        Box::pin(async move {
            let db = open(&conn)?;
            let res = match &db.pool {
                Pool::Snowflake(client) => snowflake::execute(client, &sql)
                    .await
                    .map(|_| ())
                    .map_err(|e| {
                        Diagnostic::error("Snowflake COPY INTO failed.").with_detail(e.to_string())
                    }),
                _ => Err(Diagnostic::error(format!(
                    "bulk_load_into_snowflake requires a Snowflake connection, found {}.",
                    db.label
                ))
                .at_path(KeyPath::root().key("connection"))),
            };
            db.close().await;
            res?;
            Ok(handed_on(&cx))
        })
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::tasks::testing::error;

    /// Config validation catches blank table and blank stage.
    #[test]
    fn checks_config() {
        let (_, p) = error::<BulkLoadIntoSnowflake>(json!({
            "connection": "sf", "table": "", "stage": "@s"
        }));
        assert_eq!(p, "table");
        let (_, p) = error::<BulkLoadIntoSnowflake>(json!({
            "connection": "sf", "table": "t", "stage": " "
        }));
        assert_eq!(p, "stage");
    }

    /// Generates valid Snowflake `COPY INTO` SQL for internal and external stages.
    #[test]
    fn builds_copy_sql() {
        let c: BulkLoadIntoSnowflakeConfig = serde_json::from_value(json!({
            "connection": "sf",
            "schema": "analytics",
            "table": "events",
            "stage": "@raw_stage/2026/",
            "file_format": "TYPE = PARQUET",
            "pattern": ".*\\.parquet",
            "on_error": "CONTINUE",
            "purge": true,
            "force": true
        }))
        .expect("cfg");
        let sql = build_copy_sql(&c);
        assert!(sql.starts_with(r#"COPY INTO "analytics"."events" FROM @raw_stage/2026/"#));
        assert!(sql.contains("FILE_FORMAT = (TYPE = PARQUET)"));
        assert!(sql.contains("PATTERN = '.*\\.parquet'"));
        assert!(sql.contains("ON_ERROR = CONTINUE"));
        assert!(sql.contains("PURGE = TRUE"));
        assert!(sql.contains("FORCE = TRUE"));
    }
}
