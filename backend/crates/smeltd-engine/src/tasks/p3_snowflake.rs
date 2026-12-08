//! Snowflake virtual warehouse lifecycle workflow tasks:
//! `create_snowflake_warehouse`, `delete_snowflake_warehouse`,
//! `modify_snowflake_warehouse`, `start_snowflake_warehouse`, and
//! `stop_snowflake_warehouse`.

use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use super::database::{check_connection, open};
use super::handed_on;
use crate::connections::ConnectionRef;
use crate::registry::{Category, TaskSpec};
use crate::workflow::{Task, TaskContext, TaskFuture};

/// Quotes a Snowflake warehouse identifier safely.
fn quote_wh(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// Executes a single DDL statement against a configured Snowflake connection.
async fn run_ddl(conn: &ConnectionRef, sql: &str) -> Result<(), Diagnostic> {
    let db = open(conn)?;
    let res = db.run_script(sql, false).await;
    db.close().await;
    res.map(|_| ())
}

/// `create_snowflake_warehouse`: creates a Snowflake virtual warehouse.
pub struct CreateSnowflakeWarehouse;

/// Config of [`CreateSnowflakeWarehouse`].
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct CreateSnowflakeWarehouseConfig {
    /// Snowflake project connection.
    pub connection: ConnectionRef,
    /// Virtual warehouse name.
    pub warehouse: String,
    /// Warehouse size (e.g. `XSMALL`, `SMALL`, `MEDIUM`, `LARGE`; default `"XSMALL"`).
    #[serde(default = "default_size")]
    pub size: String,
    /// Auto-suspend timeout in seconds (default `300`).
    #[serde(default = "default_auto_suspend")]
    pub auto_suspend: u64,
    /// Automatically resume when a query arrives (default `true`).
    #[serde(default = "default_true")]
    pub auto_resume: bool,
    /// Succeed silently if the warehouse already exists (default `true`).
    #[serde(default = "default_true")]
    pub if_not_exists: bool,
}

/// Default warehouse size `"XSMALL"`.
fn default_size() -> String {
    "XSMALL".to_string()
}

/// Default auto-suspend `300` seconds.
fn default_auto_suspend() -> u64 {
    300
}

/// Default `true`.
fn default_true() -> bool {
    true
}

impl TaskSpec for CreateSnowflakeWarehouse {
    const TYPE: &'static str = "create_snowflake_warehouse";
    const CATEGORY: Category = Category::General;
    const ICON: &'static str = "snowflake";
    type Config = CreateSnowflakeWarehouseConfig;
    const DESCRIPTION: &'static str = "Creates a Snowflake virtual warehouse with configurable size and auto-suspend/resume settings.";
    const EXAMPLE: &'static str = r#"- id: create_wh
  type: create_snowflake_warehouse
  connection: sf_prod
  warehouse: ETL_WH
  size: SMALL
"#;

    /// Validates connection and non-blank `warehouse`.
    fn build(c: Self::Config) -> Result<Box<dyn Task>, Diagnostic> {
        check_connection(&c.connection)?;
        if c.warehouse.trim().is_empty() {
            return Err(Diagnostic::error("`warehouse` must not be blank.")
                .at_path(KeyPath::root().key("warehouse")));
        }
        Ok(Box::new(CreateRunner(c)))
    }
}

/// Runnable [`CreateSnowflakeWarehouse`].
struct CreateRunner(CreateSnowflakeWarehouseConfig);

impl CreateRunner {
    /// Builds the `CREATE WAREHOUSE` SQL statement.
    fn sql(&self) -> String {
        let ine = if self.0.if_not_exists {
            "IF NOT EXISTS "
        } else {
            ""
        };
        let resume = if self.0.auto_resume { "TRUE" } else { "FALSE" };
        format!(
            "CREATE WAREHOUSE {ine}{} WITH WAREHOUSE_SIZE = '{}' AUTO_SUSPEND = {} AUTO_RESUME = {resume}",
            quote_wh(&self.0.warehouse),
            self.0.size.trim(),
            self.0.auto_suspend
        )
    }
}

impl Task for CreateRunner {
    /// Executes `CREATE WAREHOUSE` on the Snowflake connection.
    fn run(&self, cx: TaskContext) -> TaskFuture {
        let conn = self.0.connection.clone();
        let sql = self.sql();
        Box::pin(async move {
            run_ddl(&conn, &sql).await?;
            Ok(handed_on(&cx))
        })
    }
}

/// `delete_snowflake_warehouse`: drops a Snowflake virtual warehouse.
pub struct DeleteSnowflakeWarehouse;

/// Config of [`DeleteSnowflakeWarehouse`].
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct DeleteSnowflakeWarehouseConfig {
    /// Snowflake project connection.
    pub connection: ConnectionRef,
    /// Virtual warehouse name to drop.
    pub warehouse: String,
    /// Succeed silently if the warehouse does not exist (default `true`).
    #[serde(default = "default_true")]
    pub if_exists: bool,
}

impl TaskSpec for DeleteSnowflakeWarehouse {
    const TYPE: &'static str = "delete_snowflake_warehouse";
    const CATEGORY: Category = Category::General;
    const ICON: &'static str = "snowflake";
    type Config = DeleteSnowflakeWarehouseConfig;
    const DESCRIPTION: &'static str = "Drops a Snowflake virtual warehouse.";
    const EXAMPLE: &'static str = r#"- id: drop_wh
  type: delete_snowflake_warehouse
  connection: sf_prod
  warehouse: ETL_WH
"#;

    /// Validates connection and non-blank `warehouse`.
    fn build(c: Self::Config) -> Result<Box<dyn Task>, Diagnostic> {
        check_connection(&c.connection)?;
        if c.warehouse.trim().is_empty() {
            return Err(Diagnostic::error("`warehouse` must not be blank.")
                .at_path(KeyPath::root().key("warehouse")));
        }
        Ok(Box::new(DeleteRunner(c)))
    }
}

/// Runnable [`DeleteSnowflakeWarehouse`].
struct DeleteRunner(DeleteSnowflakeWarehouseConfig);

impl Task for DeleteRunner {
    /// Executes `DROP WAREHOUSE` on the Snowflake connection.
    fn run(&self, cx: TaskContext) -> TaskFuture {
        let conn = self.0.connection.clone();
        let ie = if self.0.if_exists { "IF EXISTS " } else { "" };
        let sql = format!("DROP WAREHOUSE {ie}{}", quote_wh(&self.0.warehouse));
        Box::pin(async move {
            run_ddl(&conn, &sql).await?;
            Ok(handed_on(&cx))
        })
    }
}

/// `modify_snowflake_warehouse`: alters properties of an existing Snowflake warehouse.
pub struct ModifySnowflakeWarehouse;

/// Config of [`ModifySnowflakeWarehouse`].
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ModifySnowflakeWarehouseConfig {
    /// Snowflake project connection.
    pub connection: ConnectionRef,
    /// Virtual warehouse name to alter.
    pub warehouse: String,
    /// Optional new warehouse size (e.g. `MEDIUM`).
    #[serde(default)]
    pub size: Option<String>,
    /// Optional new auto-suspend timeout in seconds.
    #[serde(default)]
    pub auto_suspend: Option<u64>,
    /// Optional new auto-resume boolean.
    #[serde(default)]
    pub auto_resume: Option<bool>,
}

impl TaskSpec for ModifySnowflakeWarehouse {
    const TYPE: &'static str = "modify_snowflake_warehouse";
    const CATEGORY: Category = Category::General;
    const ICON: &'static str = "snowflake";
    type Config = ModifySnowflakeWarehouseConfig;
    const DESCRIPTION: &'static str =
        "Alters size, auto-suspend, or auto-resume settings of a Snowflake virtual warehouse.";
    const EXAMPLE: &'static str = r#"- id: resize_wh
  type: modify_snowflake_warehouse
  connection: sf_prod
  warehouse: ETL_WH
  size: MEDIUM
"#;

    /// Validates connection, `warehouse`, and at least one property to alter.
    fn build(c: Self::Config) -> Result<Box<dyn Task>, Diagnostic> {
        check_connection(&c.connection)?;
        if c.warehouse.trim().is_empty() {
            return Err(Diagnostic::error("`warehouse` must not be blank.")
                .at_path(KeyPath::root().key("warehouse")));
        }
        if c.size.is_none() && c.auto_suspend.is_none() && c.auto_resume.is_none() {
            return Err(Diagnostic::error(
                "Specify at least one of `size`, `auto_suspend`, or `auto_resume`.",
            ));
        }
        Ok(Box::new(ModifyRunner(c)))
    }
}

/// Runnable [`ModifySnowflakeWarehouse`].
struct ModifyRunner(ModifySnowflakeWarehouseConfig);

impl Task for ModifyRunner {
    /// Executes `ALTER WAREHOUSE ... SET ...` on the Snowflake connection.
    fn run(&self, cx: TaskContext) -> TaskFuture {
        let conn = self.0.connection.clone();
        let mut parts = Vec::new();
        if let Some(sz) = &self.0.size {
            parts.push(format!("WAREHOUSE_SIZE = '{}'", sz.trim()));
        }
        if let Some(s) = self.0.auto_suspend {
            parts.push(format!("AUTO_SUSPEND = {s}"));
        }
        if let Some(r) = self.0.auto_resume {
            parts.push(format!(
                "AUTO_RESUME = {}",
                if r { "TRUE" } else { "FALSE" }
            ));
        }
        let sql = format!(
            "ALTER WAREHOUSE {} SET {}",
            quote_wh(&self.0.warehouse),
            parts.join(" ")
        );
        Box::pin(async move {
            run_ddl(&conn, &sql).await?;
            Ok(handed_on(&cx))
        })
    }
}

/// Shared config for [`StartSnowflakeWarehouse`] and [`StopSnowflakeWarehouse`].
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SnowflakeWarehouseActionConfig {
    /// Snowflake project connection.
    pub connection: ConnectionRef,
    /// Virtual warehouse name.
    pub warehouse: String,
}

/// `start_snowflake_warehouse`: resumes a suspended Snowflake virtual warehouse.
pub struct StartSnowflakeWarehouse;

impl TaskSpec for StartSnowflakeWarehouse {
    const TYPE: &'static str = "start_snowflake_warehouse";
    const CATEGORY: Category = Category::General;
    const ICON: &'static str = "play";
    type Config = SnowflakeWarehouseActionConfig;
    const DESCRIPTION: &'static str = "Resumes a suspended Snowflake virtual warehouse.";
    const EXAMPLE: &'static str = r#"- id: start_wh
  type: start_snowflake_warehouse
  connection: sf_prod
  warehouse: ETL_WH
"#;

    /// Validates connection and non-blank `warehouse`.
    fn build(c: Self::Config) -> Result<Box<dyn Task>, Diagnostic> {
        check_connection(&c.connection)?;
        if c.warehouse.trim().is_empty() {
            return Err(Diagnostic::error("`warehouse` must not be blank.")
                .at_path(KeyPath::root().key("warehouse")));
        }
        Ok(Box::new(StateRunner {
            cfg: c,
            resume: true,
        }))
    }
}

/// `stop_snowflake_warehouse`: suspends a running Snowflake virtual warehouse.
pub struct StopSnowflakeWarehouse;

impl TaskSpec for StopSnowflakeWarehouse {
    const TYPE: &'static str = "stop_snowflake_warehouse";
    const CATEGORY: Category = Category::General;
    const ICON: &'static str = "square";
    type Config = SnowflakeWarehouseActionConfig;
    const DESCRIPTION: &'static str = "Suspends a running Snowflake virtual warehouse.";
    const EXAMPLE: &'static str = r#"- id: stop_wh
  type: stop_snowflake_warehouse
  connection: sf_prod
  warehouse: ETL_WH
"#;

    /// Validates connection and non-blank `warehouse`.
    fn build(c: Self::Config) -> Result<Box<dyn Task>, Diagnostic> {
        check_connection(&c.connection)?;
        if c.warehouse.trim().is_empty() {
            return Err(Diagnostic::error("`warehouse` must not be blank.")
                .at_path(KeyPath::root().key("warehouse")));
        }
        Ok(Box::new(StateRunner {
            cfg: c,
            resume: false,
        }))
    }
}

/// Runnable resume/suspend task for Snowflake warehouses.
struct StateRunner {
    /// Warehouse config.
    cfg: SnowflakeWarehouseActionConfig,
    /// `true` for RESUME, `false` for SUSPEND.
    resume: bool,
}

impl Task for StateRunner {
    /// Executes `ALTER WAREHOUSE ... RESUME|SUSPEND`.
    fn run(&self, cx: TaskContext) -> TaskFuture {
        let conn = self.cfg.connection.clone();
        let action = if self.resume { "RESUME" } else { "SUSPEND" };
        let sql = format!("ALTER WAREHOUSE {} {action}", quote_wh(&self.cfg.warehouse));
        Box::pin(async move {
            run_ddl(&conn, &sql).await?;
            Ok(handed_on(&cx))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn generates_valid_snowflake_warehouse_ddl() {
        let r = CreateRunner(CreateSnowflakeWarehouseConfig {
            connection: ConnectionRef::Named("sf".to_string()),
            warehouse: "ETL_WH".to_string(),
            size: "MEDIUM".to_string(),
            auto_suspend: 60,
            auto_resume: true,
            if_not_exists: true,
        });
        assert_eq!(
            r.sql(),
            "CREATE WAREHOUSE IF NOT EXISTS \"ETL_WH\" WITH WAREHOUSE_SIZE = 'MEDIUM' AUTO_SUSPEND = 60 AUTO_RESUME = TRUE"
        );
    }
}
