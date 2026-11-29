//! `sql` task: runs SQL on a database connection.
//!
//! ```yaml
//! - id: archive
//!   type: sql
//!   connection: shop         # connections/shop.yaml in the project
//!   sql: |                   # or `file: sql/archive.sql`
//!     UPDATE orders SET archived = true WHERE day < '${cutoff}';
//!     DELETE FROM carts WHERE created < '${cutoff}';
//!   transaction: true        # default true
//! ```
//!
//! The script holds any number of statements separated by `;` and runs
//! once per firing (per record with `for_each_record`). With `transaction: true` it is one
//! transaction: a failing statement leaves the database as it was. Set it
//! to false for statements a transaction refuses (`VACUUM`, `CREATE INDEX
//! CONCURRENTLY`); each statement is then kept as soon as it ran.
//!
//! The task fails when the database refuses a statement, so `on_success`
//! and `on_failure` edges pick the next task. Rows the statements changed
//! count as records written. The previous result is handed on unchanged.

use std::sync::Arc;

use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use super::database::{check_connection, not_blank, open};
use crate::connections::ConnectionRef;
use crate::nodes::file_read;
use crate::registry::{Category, TaskSpec};
use crate::workflow::{Task, TaskContext, TaskFuture};

/// `sql`: runs a SQL script on a connection.
pub struct Sql;

/// Config of [`Sql`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SqlConfig {
    /// Connection to run on.
    pub connection: ConnectionRef,
    /// The statements, separated by `;`. Give this or `file`.
    #[serde(default)]
    #[schemars(extend("x-smeltd-widget" = "sql"))]
    pub sql: Option<String>,
    /// File holding the statements (UTF-8), relative to the workflow's
    /// folder. Give this or `sql`.
    #[serde(default)]
    pub file: Option<String>,
    /// Run the whole script as one transaction (default true).
    #[serde(default = "yes")]
    pub transaction: bool,
}

/// Default of [`SqlConfig::transaction`].
const fn yes() -> bool {
    true
}

/// Where the script comes from.
#[derive(Debug)]
enum Script {
    /// Written in the task.
    Text(String),
    /// Read from this file at run time.
    File(String),
}

/// Runnable [`Sql`].
#[derive(Debug)]
struct Running {
    /// Where to run.
    connection: ConnectionRef,
    /// What to run.
    script: Script,
    /// One transaction around the script.
    transaction: bool,
}

impl TaskSpec for Sql {
    const TYPE: &'static str = "sql";
    const CATEGORY: Category = Category::Scripting;
    const ICON: &'static str = "database";
    type Config = SqlConfig;
    const DESCRIPTION: &'static str = "Runs SQL on a database connection.";
    const EXAMPLE: &'static str = r#"- id: archive
  type: sql
  connection: shop         # connections/shop.yaml in the project
  sql: |                   # or `file: sql/archive.sql`
    UPDATE orders SET archived = true WHERE day < '${cutoff}';
    DELETE FROM carts WHERE created < '${cutoff}';
  transaction: true        # default true
"#;

    /// Checks the connection and that exactly one of `sql` and `file` is
    /// given, not blank.
    fn build(c: SqlConfig) -> Result<Box<dyn Task>, Diagnostic> {
        check_connection(&c.connection)?;
        let script = match (c.sql, c.file) {
            (Some(_), Some(_)) => {
                return Err(Diagnostic::error("Give \"sql\" or \"file\", not both.")
                    .at_path(KeyPath::root().key("file")));
            }
            (None, None) => {
                return Err(
                    Diagnostic::error("Give the SQL to run in \"sql\" or a \"file\".")
                        .at_path(KeyPath::root().key("sql")),
                );
            }
            (Some(sql), None) => {
                not_blank("sql", &sql)?;
                Script::Text(sql)
            }
            (None, Some(file)) => {
                file_read::check_file(&file)?;
                Script::File(file)
            }
        };
        Ok(Box::new(Arc::new(Running {
            connection: c.connection,
            script,
            transaction: c.transaction,
        })))
    }
}

impl Task for Arc<Running> {
    /// Reads the script when it is a file, runs it and counts the rows it
    /// changed.
    fn run(&self, cx: TaskContext) -> TaskFuture {
        let me = Arc::clone(self);
        Box::pin(async move {
            let script = match &me.script {
                Script::Text(sql) => sql.clone(),
                Script::File(file) => read(file, &cx).await?,
            };
            let db = open(&me.connection)?;
            let done = db.run_script(&script, me.transaction).await;
            db.close().await;
            Ok(crate::workflow::TaskResult {
                records_out: done?,
                ..super::handed_on(&cx)
            })
        })
    }
}

/// The text of script `file`, found from the workflow's folder.
///
/// # Errors
/// The file is missing, unreadable or not UTF-8.
async fn read(file: &str, cx: &TaskContext) -> Result<String, Diagnostic> {
    let bytes = super::read_bytes(file, &cx.vars.place(file, None)?, false).await?;
    String::from_utf8(bytes).map_err(|e| {
        Diagnostic::error(format!("The SQL file \"{file}\" isn't UTF-8 text."))
            .with_detail(e.to_string())
    })
}

#[cfg(test)]
mod tests;
