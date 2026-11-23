//! Database condition tasks: `table_exists`,
//! `evaluate_records_number_in_a_table` and `check_connections`.
//!
//! ```yaml
//! - id: has_orders
//!   type: table_exists
//!   connection: shop         # connections/shop.yaml in the project
//!   schema: sales            # optional: the connection's current schema
//!   table: orders
//! - id: enough_rows
//!   type: evaluate_records_number_in_a_table
//!   connection: shop
//!   table: orders            # or `sql:` to count the rows of a query
//!   condition: { field: rows, op: ge, value: 100 }   # default: rows > 0
//! - id: reachable
//!   type: check_connections
//!   connections: [shop, warehouse]
//! ```
//!
//! Each succeeds when its check holds and fails otherwise, so `on_success`
//! and `on_failure` edges pick the next task. A problem never shows a
//! secret value. The previous result is handed on unchanged.

use std::sync::Arc;

use arrow_array::{Array, Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};
use smeltd_spec::connection::is_connection_name;

use crate::condition::{Condition, Op, Rule};
use crate::connections::{ConnectionRef, Database};
use crate::registry::{Category, TaskSpec};
use crate::workflow::{Task, TaskContext, TaskFuture};

/// Name of the one field the row-count condition sees.
const ROWS: &str = "rows";

/// Checks a `connection` key: a name is fine (the run reads the file), a
/// read connection must have fitting keys.
///
/// # Errors
/// The first problem of the read connection, at its key under
/// `connection`.
pub(super) fn check_connection(c: &ConnectionRef) -> Result<(), Diagnostic> {
    let at = KeyPath::root().key("connection");
    match c {
        ConnectionRef::Named(_) => Ok(()),
        ConnectionRef::Resolved(conn) => match conn.problems().into_iter().next() {
            None => Ok(()),
            Some(p) => {
                let path = p.key.split('.').fold(at, KeyPath::key);
                Err(Diagnostic::error(format!("{}: {}", conn.label(), p.message)).at_path(path))
            }
        },
    }
}

/// The database of a `connection` key at run time.
///
/// # Errors
/// A connection the run didn't read (outside a project), or one that
/// can't be opened.
pub(super) fn open(c: &ConnectionRef) -> Result<Database, Diagnostic> {
    let at = KeyPath::root().key("connection");
    match c {
        ConnectionRef::Named(name) => Err(Diagnostic::error(format!(
            "connection \"{name}\" wasn't read: run the workflow from its project."
        ))
        .at_path(at)),
        ConnectionRef::Resolved(conn) => Database::open(conn).map_err(|d| d.under(&at)),
    }
}

/// `value` of `key`, which must not be blank.
///
/// # Errors
/// A blank value, at `key`.
pub(super) fn not_blank(key: &str, value: &str) -> Result<(), Diagnostic> {
    if value.trim().is_empty() {
        return Err(Diagnostic::error(format!("\"{key}\" can't be empty."))
            .at_path(KeyPath::root().key(key)));
    }
    Ok(())
}

/// `table_exists`: succeeds only when a table or view is there.
pub struct TableExists;

/// Config of [`TableExists`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct TableExistsConfig {
    /// Connection to look in.
    pub connection: ConnectionRef,
    /// Schema (PostgreSQL, SQL Server) or database (MySQL) holding the
    /// table; the connection's current one when left out.
    #[serde(default)]
    pub schema: Option<String>,
    /// Table or view name, as the database stores it.
    pub table: String,
}

impl TaskSpec for TableExists {
    const TYPE: &'static str = "table_exists";
    const CATEGORY: Category = Category::Conditions;
    const ICON: &'static str = "table-properties";
    type Config = TableExistsConfig;
    const DESCRIPTION: &'static str = "Succeeds only when a table or view is there.";
    const EXAMPLE: &'static str = r#"- id: has_orders
  type: table_exists
  connection: shop         # connections/shop.yaml in the project
  schema: sales            # optional: the connection's current schema
  table: orders
"#;

    /// Checks the connection and that a table is named.
    fn build(c: TableExistsConfig) -> Result<Box<dyn Task>, Diagnostic> {
        check_connection(&c.connection)?;
        not_blank("table", &c.table)?;
        Ok(Box::new(Arc::new(c)))
    }
}

impl Task for Arc<TableExistsConfig> {
    /// Looks the table up; fails when it isn't there.
    fn run(&self, cx: TaskContext) -> TaskFuture {
        let c = Arc::clone(self);
        Box::pin(async move {
            let db = open(&c.connection)?;
            let found = db.table_exists(c.schema.as_deref(), &c.table).await;
            db.close().await;
            if !found? {
                let name = match &c.schema {
                    Some(s) => format!("{s}.{}", c.table),
                    None => c.table.clone(),
                };
                return Err(Diagnostic::error(format!(
                    "The table \"{name}\" isn't there."
                )));
            }
            Ok(super::handed_on(&cx))
        })
    }
}

/// `evaluate_records_number_in_a_table`: succeeds only when the row count
/// of a table or query meets a condition.
pub struct EvaluateRecordsNumber;

/// Config of [`EvaluateRecordsNumber`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct EvaluateRecordsNumberConfig {
    /// Connection to count in.
    pub connection: ConnectionRef,
    /// Schema of `table`; the connection's current one when left out.
    #[serde(default)]
    pub schema: Option<String>,
    /// Table whose rows are counted. Give this or `sql`.
    #[serde(default)]
    pub table: Option<String>,
    /// Query whose rows are counted. Give this or `table`.
    #[serde(default)]
    #[schemars(extend("x-smeltd-widget" = "sql"))]
    pub sql: Option<String>,
    /// Condition on the count, a field named `rows`. Default: `rows > 0`.
    #[serde(default)]
    pub condition: Option<Condition>,
}

/// What a row count is taken of.
#[derive(Debug)]
enum Counted {
    /// A table, in a schema when given.
    Table(Option<String>, String),
    /// A query.
    Sql(String),
}

/// Runnable [`EvaluateRecordsNumber`].
struct Counting {
    /// Where to count.
    connection: ConnectionRef,
    /// What to count.
    counted: Counted,
    /// The condition on `rows`, compiled.
    rule: Rule,
}

impl TaskSpec for EvaluateRecordsNumber {
    const TYPE: &'static str = "evaluate_records_number_in_a_table";
    const CATEGORY: Category = Category::Conditions;
    const ICON: &'static str = "rows-3";
    type Config = EvaluateRecordsNumberConfig;
    const DESCRIPTION: &'static str =
        "Succeeds only when the row count of a table or query meets a condition.";
    const EXAMPLE: &'static str = r#"- id: enough_rows
  type: evaluate_records_number_in_a_table
  connection: shop
  table: orders            # or `sql:` to count the rows of a query
  condition: { field: rows, op: ge, value: 100 }   # default: rows > 0
"#;

    /// Checks the connection, that exactly one of `table` and `sql` is
    /// given (not blank), and that the condition fits a `rows` number.
    fn build(c: EvaluateRecordsNumberConfig) -> Result<Box<dyn Task>, Diagnostic> {
        check_connection(&c.connection)?;
        let counted = counted(c.schema, c.table, c.sql)?;
        let at = KeyPath::root().key("condition");
        let condition = c.condition.unwrap_or_else(|| Condition {
            field: Some(ROWS.to_owned()),
            op: Some(Op::Gt),
            value: Some(0.into()),
            ..Condition::default()
        });
        let rule = condition.compile().map_err(|d| d.under(&at))?;
        rule.bind(rows_record(0).schema_ref())
            .map_err(|d| d.under(&at))?;
        Ok(Box::new(Arc::new(Counting {
            connection: c.connection,
            counted,
            rule,
        })))
    }
}

/// What to count: exactly one of `table` (with its `schema`) and `sql`.
///
/// # Errors
/// Both or neither given, a blank one, or `schema` with `sql`.
fn counted(
    schema: Option<String>,
    table: Option<String>,
    sql: Option<String>,
) -> Result<Counted, Diagnostic> {
    let at = |key: &str| KeyPath::root().key(key);
    match (table, sql) {
        (Some(_), Some(_)) => {
            Err(Diagnostic::error("Give \"table\" or \"sql\", not both.").at_path(at("sql")))
        }
        (None, None) => Err(
            Diagnostic::error("Say what to count: give \"table\" or \"sql\".").at_path(at("table")),
        ),
        (Some(t), None) => {
            not_blank("table", &t)?;
            Ok(Counted::Table(schema, t))
        }
        (None, Some(sql)) => {
            not_blank("sql", &sql)?;
            if schema.is_some() {
                return Err(Diagnostic::error(
                    "\"schema\" goes with \"table\"; name the schema in the query instead.",
                )
                .at_path(at("schema")));
            }
            Ok(Counted::Sql(sql))
        }
    }
}

/// One record with the field `rows` holding `n`.
fn rows_record(n: i64) -> RecordBatch {
    let schema = Schema::new(vec![Field::new(ROWS, DataType::Int64, false)]);
    RecordBatch::try_new(Arc::new(schema), vec![Arc::new(Int64Array::from(vec![n]))])
        .expect("one Int64 column fits its schema")
}

impl Counting {
    /// Counts the rows.
    ///
    /// # Errors
    /// The database can't be reached or refuses the count.
    async fn count(&self) -> Result<i64, Diagnostic> {
        let db = open(&self.connection)?;
        let n = match &self.counted {
            Counted::Table(schema, table) => db.count_table(schema.as_deref(), table).await,
            Counted::Sql(sql) => db.count_rows(sql).await,
        };
        db.close().await;
        n
    }

    /// Whether the condition holds for `n` rows (a null result counts as
    /// not).
    ///
    /// # Errors
    /// Arrow failing on one record.
    fn holds(&self, n: i64) -> Result<bool, Diagnostic> {
        let record = rows_record(n);
        let mask = self.rule.bind(record.schema_ref())?.mask(&record)?;
        Ok(mask.is_valid(0) && mask.value(0))
    }
}

impl Task for Arc<Counting> {
    /// Counts, then succeeds when the condition holds.
    fn run(&self, cx: TaskContext) -> TaskFuture {
        let this = Arc::clone(self);
        Box::pin(async move {
            let n = this.count().await?;
            if this.holds(n)? {
                Ok(super::handed_on(&cx))
            } else {
                Err(Diagnostic::error(format!(
                    "The row count ({n}) doesn't meet the condition."
                )))
            }
        })
    }
}

/// `check_connections`: succeeds only when every listed connection
/// answers.
pub struct CheckConnections;

/// Config of [`CheckConnections`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct CheckConnectionsConfig {
    /// Names of connection files in the project's `connections/` folder.
    pub connections: Vec<String>,
}

impl TaskSpec for CheckConnections {
    const TYPE: &'static str = "check_connections";
    const CATEGORY: Category = Category::Conditions;
    const ICON: &'static str = "plug-zap";
    type Config = CheckConnectionsConfig;
    const DESCRIPTION: &'static str = "Succeeds only when every listed connection answers.";
    const EXAMPLE: &'static str = r#"- id: reachable
  type: check_connections
  connections: [shop, warehouse]
"#;

    /// Checks that at least one connection is listed and every name can
    /// name a connection file.
    fn build(c: CheckConnectionsConfig) -> Result<Box<dyn Task>, Diagnostic> {
        let at = KeyPath::root().key("connections");
        if c.connections.is_empty() {
            return Err(Diagnostic::error("List the connections to check.").at_path(at));
        }
        for (i, name) in c.connections.iter().enumerate() {
            if !is_connection_name(name) {
                return Err(Diagnostic::error(format!(
                    "\"{name}\" can't name a connection. Use letters, digits, \"_\" and \"-\"."
                ))
                .at_path(at.index(i)));
            }
        }
        Ok(Box::new(Arc::new(c.connections)))
    }
}

/// Connects with the project's connection `name` and asks its version.
///
/// # Errors
/// The file can't be read or the database doesn't answer; secret values
/// are hidden.
async fn answers(cx: &TaskContext, name: &str) -> Result<(), Diagnostic> {
    let opened = cx.run.open_connection(name).map_err(|ds| {
        ds.into_iter()
            .next()
            .unwrap_or_else(|| Diagnostic::error(format!("connection \"{name}\" can't be opened.")))
    })?;
    let answer = opened.database.version().await;
    opened.database.close().await;
    answer.map(drop).map_err(|d| opened.hide(d))
}

impl Task for Arc<Vec<String>> {
    /// Tries every connection; fails naming the first that doesn't answer
    /// and how many didn't.
    fn run(&self, cx: TaskContext) -> TaskFuture {
        let names = Arc::clone(self);
        Box::pin(async move {
            let tries = names.iter().map(|n| answers(&cx, n));
            let failed: Vec<Diagnostic> = futures_util::future::join_all(tries)
                .await
                .into_iter()
                .filter_map(Result::err)
                .collect();
            let n = failed.len();
            match failed.into_iter().next() {
                None => Ok(super::handed_on(&cx)),
                Some(d) if n == 1 => Err(d),
                // The first problem says why; the summary says how many.
                Some(d) => Err(Diagnostic::error(format!("{n} connections don't answer."))
                    .with_detail(d.summary)),
            }
        })
    }
}

#[cfg(test)]
mod tests;
