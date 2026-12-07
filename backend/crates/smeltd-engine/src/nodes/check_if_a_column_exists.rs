//! `check_if_a_column_exists`: checks for each incoming record whether the
//! column named in `column_name_field` exists in `table` on a configured
//! database connection.
//!
//! ```yaml
//! - id: has_col
//!   type: check_if_a_column_exists
//!   connection: analytics_db
//!   table: orders
//!   column_name_field: col
//!   result_field: exists
//! ```

use std::collections::HashSet;
use std::sync::Arc;

use arrow_array::builder::BooleanBuilder;
use arrow_array::{ArrayRef, RecordBatch};
use arrow_cast::display::array_value_to_string;
use arrow_schema::{DataType, Field, Schema};
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use super::db_source::{self, LoginKeys, Source};
use super::postgres::SslMode;
use crate::connections::{ConnectionRef, Database};
use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};

/// Node type marker.
pub struct CheckIfAColumnExists;

/// Config of [`CheckIfAColumnExists`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct CheckIfAColumnExistsConfig {
    /// Named or resolved project database connection.
    #[serde(default)]
    pub connection: Option<ConnectionRef>,
    /// Optional PostgreSQL host when `connection` is omitted.
    #[serde(default)]
    pub host: Option<String>,
    /// Optional PostgreSQL port when `connection` is omitted.
    #[serde(default)]
    pub port: Option<u16>,
    /// Optional PostgreSQL database name when `connection` is omitted.
    #[serde(default)]
    pub database: Option<String>,
    /// Optional PostgreSQL username when `connection` is omitted.
    #[serde(default)]
    pub user: Option<String>,
    /// Optional PostgreSQL password when `connection` is omitted.
    #[serde(default)]
    pub password: Option<String>,
    /// Optional PostgreSQL TLS mode when `connection` is omitted.
    #[serde(default)]
    pub sslmode: Option<SslMode>,
    /// Optional schema name containing `table`.
    #[serde(default)]
    pub schema_name: Option<String>,
    /// Database table name to inspect.
    pub table: String,
    /// Input column containing the column name to check.
    pub column_name_field: String,
    /// Output boolean column name (default `"result"`).
    #[serde(default = "default_result_field")]
    pub result_field: String,
}

/// Default `result_field`.
fn default_result_field() -> String {
    "result".to_string()
}

impl NodeSpec for CheckIfAColumnExists {
    const TYPE: &'static str = "check_if_a_column_exists";
    const CATEGORY: Category = Category::Lookup;
    const ICON: &'static str = "columns-3";
    type Config = CheckIfAColumnExistsConfig;
    const DESCRIPTION: &'static str = "Checks for each incoming record whether the column named in `column_name_field` exists in `table` on the database connection.";
    const EXAMPLE: &'static str = r#"- id: has_col
  type: check_if_a_column_exists
  connection: analytics_db
  table: orders
  column_name_field: col
  result_field: exists
"#;

    /// Validates connection, `table`, and `column_name_field`.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        if config.table.trim().is_empty() {
            return Err(Diagnostic::error("`table` must not be blank.")
                .at_path(KeyPath::root().key("table")));
        }
        if config.column_name_field.trim().is_empty() {
            return Err(Diagnostic::error("`column_name_field` must not be blank.")
                .at_path(KeyPath::root().key("column_name_field")));
        }
        let login = LoginKeys {
            host: config.host.as_deref(),
            port: config.port,
            database: config.database.as_deref(),
            user: config.user.as_deref(),
            password: config.password.as_deref(),
            sslmode: config.sslmode,
        };
        let source = Source::check(config.connection, login)?;
        Ok(Box::new(Runner {
            source,
            schema_filter: config.schema_name,
            table: config.table,
            column_name_field: config.column_name_field,
            result_field: config.result_field,
        }))
    }
}

/// Runnable `check_if_a_column_exists` node.
struct Runner {
    /// Validated DB connection source.
    source: Source,
    /// Optional schema filter.
    schema_filter: Option<String>,
    /// Table to inspect.
    table: String,
    /// Input column containing candidate column names.
    column_name_field: String,
    /// Output boolean column name.
    result_field: String,
}

impl Node for Runner {
    /// Fetches columns of `table` once and appends the existence boolean per row.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let target_tbl = self.table.to_ascii_lowercase();
            let mut known: HashSet<String> = HashSet::new();
            match &self.source {
                Source::Named(name) => return Err(db_source::not_read(name)),
                Source::Connection(c) => {
                    let db = Database::open(c)?;
                    for col in db.columns().await? {
                        if let Some(f) = &self.schema_filter
                            && col.schema != *f
                        {
                            continue;
                        }
                        if col.table.to_ascii_lowercase() == target_tbl {
                            known.insert(col.column.to_ascii_lowercase());
                        }
                    }
                }
                Source::Login(server) => {
                    let mut conn = server.connect().await?;
                    let rows: Vec<(String, String, String)> = sqlx::query_as(
                        "SELECT table_schema::text, table_name::text, column_name::text \
                         FROM information_schema.columns \
                         WHERE table_schema NOT IN ('pg_catalog', 'information_schema')",
                    )
                    .fetch_all(&mut conn)
                    .await
                    .map_err(|e| {
                        Diagnostic::error("Failed to list PostgreSQL columns.")
                            .with_detail(e.to_string())
                    })?;
                    for (sch, tbl, col_name) in rows {
                        if let Some(f) = &self.schema_filter
                            && sch != *f
                        {
                            continue;
                        }
                        if tbl.to_ascii_lowercase() == target_tbl {
                            known.insert(col_name.to_ascii_lowercase());
                        }
                    }
                }
            }

            while let Some(batch) = io.input.recv().await {
                if io.env.cancel.is_cancelled() {
                    break;
                }
                let schema = batch.schema();
                let idx = schema.index_of(&self.column_name_field).map_err(|_| {
                    Diagnostic::error(format!(
                        "Column \"{}\" not found in input.",
                        self.column_name_field
                    ))
                })?;
                let col = batch.column(idx);
                let mut res_b = BooleanBuilder::with_capacity(batch.num_rows());
                for row in 0..batch.num_rows() {
                    let found = if col.is_null(row) {
                        false
                    } else {
                        let c = array_value_to_string(col, row).unwrap_or_default();
                        known.contains(&c.trim().to_ascii_lowercase())
                    };
                    res_b.append_value(found);
                }

                let mut fields: Vec<Arc<Field>> = schema.fields().iter().cloned().collect();
                fields.push(Arc::new(Field::new(
                    &self.result_field,
                    DataType::Boolean,
                    false,
                )));
                let mut cols = batch.columns().to_vec();
                cols.push(Arc::new(res_b.finish()) as ArrayRef);
                let out =
                    RecordBatch::try_new(Arc::new(Schema::new(fields)), cols).map_err(|e| {
                        Diagnostic::error("Failed to append column_exists column.")
                            .with_detail(e.to_string())
                    })?;
                if !io.output.send(out).await {
                    break;
                }
            }
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use arrow_array::{BooleanArray, StringArray};

    use super::*;
    use crate::connections::{Connection, Driver, PoolConfig};
    use crate::nodes::testing::collect;

    #[tokio::test]
    async fn checks_column_existence_in_sqlite() {
        let dir = tempfile::tempdir().expect("tmp");
        let db_path = dir.path().join("c.db");
        let opts = sqlx::sqlite::SqliteConnectOptions::new()
            .filename(&db_path)
            .create_if_missing(true);
        let pool = sqlx::SqlitePool::connect_with(opts).await.expect("connect");
        sqlx::query("CREATE TABLE orders (id INTEGER, email TEXT)")
            .execute(&pool)
            .await
            .expect("create");
        pool.close().await;

        let conn = Connection {
            name: None,
            driver: Driver::Sqlite,
            host: None,
            port: None,
            database: db_path.display().to_string(),
            user: None,
            password: None,
            sslmode: crate::connections::SslMode::Disable,
            options: Default::default(),
            pool: PoolConfig::default(),
        };

        let schema = Arc::new(Schema::new(vec![Field::new("col", DataType::Utf8, false)]));
        let batch = RecordBatch::try_new(
            schema,
            vec![Arc::new(StringArray::from(vec!["email", "ghost_col"]))],
        )
        .expect("batch");

        let cfg = CheckIfAColumnExistsConfig {
            connection: Some(ConnectionRef::Resolved(Box::new(conn))),
            host: None,
            port: None,
            database: None,
            user: None,
            password: None,
            sslmode: None,
            schema_name: None,
            table: "orders".to_string(),
            column_name_field: "col".to_string(),
            result_field: "exists".to_string(),
        };
        let out = collect(
            CheckIfAColumnExists::build(cfg).expect("build"),
            vec![batch],
        )
        .await
        .expect("run");
        let exists = out[0]
            .column(1)
            .as_any()
            .downcast_ref::<BooleanArray>()
            .expect("bool");
        assert!(exists.value(0));
        assert!(!exists.value(1));
    }
}
