//! `get_table_names`: inspects a configured database connection and emits one
//! record per table/view with its schema name, table name, and column count.
//!
//! ```yaml
//! - id: list_tables
//!   type: get_table_names
//!   connection: analytics_db
//! ```

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::builder::{Int64Builder, StringBuilder};
use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::Diagnostic;

use super::db_source::{self, LoginKeys, Source};
use super::postgres::SslMode;
use crate::connections::{ConnectionRef, Database};
use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};

/// Node type marker.
pub struct GetTableNames;

/// Config of [`GetTableNames`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct GetTableNamesConfig {
    /// Named or resolved project connection (supports all database drivers).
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
    /// Optional schema name filter (exact match).
    #[serde(default)]
    pub schema_name: Option<String>,
    /// Output column name for the table name (default `"table_name"`).
    #[serde(default = "default_table_name_field")]
    pub table_name_field: String,
    /// Output column name for the schema name (default `"schema"`).
    #[serde(default = "default_schema_field")]
    pub schema_field: String,
}

/// Default `table_name_field`.
fn default_table_name_field() -> String {
    "table_name".to_string()
}

/// Default `schema_field`.
fn default_schema_field() -> String {
    "schema".to_string()
}

impl NodeSpec for GetTableNames {
    const TYPE: &'static str = "get_table_names";
    const CATEGORY: Category = Category::Input;
    const ICON: &'static str = "table-2";
    type Config = GetTableNamesConfig;
    const DESCRIPTION: &'static str = "Queries a database connection for all user tables and views and emits one record per table.";
    const EXAMPLE: &'static str = r#"- id: list_tables
  type: get_table_names
  connection: analytics_db
"#;

    /// Validates connection or inline login keys.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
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
            table_name_field: config.table_name_field,
            schema_field: config.schema_field,
        }))
    }
}

/// Runnable `get_table_names` node.
struct Runner {
    /// Validated database connection source.
    source: Source,
    /// Optional exact schema filter.
    schema_filter: Option<String>,
    /// Output column name for table names.
    table_name_field: String,
    /// Output column name for schema names.
    schema_field: String,
}

impl Node for Runner {
    /// Connects to the database, lists tables via [`Database::columns`], and
    /// emits `(schema, table_name, columns_count)`.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let mut tables: BTreeMap<(String, String), i64> = BTreeMap::new();
            match &self.source {
                Source::Named(name) => return Err(db_source::not_read(name)),
                Source::Connection(c) => {
                    let db = Database::open(c)?;
                    let cols = db.columns().await?;
                    for col in cols {
                        if let Some(filter) = &self.schema_filter
                            && col.schema != *filter
                        {
                            continue;
                        }
                        *tables.entry((col.schema, col.table)).or_insert(0) += 1;
                    }
                }
                Source::Login(server) => {
                    let mut conn = server.connect().await?;
                    let rows: Vec<(String, String, i64)> = sqlx::query_as(
                        "SELECT table_schema::text, table_name::text, COUNT(*)::bigint \
                         FROM information_schema.columns \
                         WHERE table_schema NOT IN ('pg_catalog', 'information_schema') \
                         GROUP BY table_schema, table_name \
                         ORDER BY table_schema, table_name",
                    )
                    .fetch_all(&mut conn)
                    .await
                    .map_err(|e| {
                        Diagnostic::error("Failed to list PostgreSQL tables.")
                            .with_detail(e.to_string())
                    })?;
                    for (sch, tbl, cnt) in rows {
                        if let Some(filter) = &self.schema_filter
                            && sch != *filter
                        {
                            continue;
                        }
                        tables.insert((sch, tbl), cnt);
                    }
                }
            }

            let mut schema_b = StringBuilder::new();
            let mut table_b = StringBuilder::new();
            let mut count_b = Int64Builder::new();
            for ((sch, tbl), cnt) in tables {
                schema_b.append_value(sch);
                table_b.append_value(tbl);
                count_b.append_value(cnt);
            }

            let schema = Arc::new(Schema::new(vec![
                Field::new(&self.schema_field, DataType::Utf8, false),
                Field::new(&self.table_name_field, DataType::Utf8, false),
                Field::new("columns_count", DataType::Int64, false),
            ]));
            let batch = RecordBatch::try_new(
                schema,
                vec![
                    Arc::new(schema_b.finish()) as ArrayRef,
                    Arc::new(table_b.finish()) as ArrayRef,
                    Arc::new(count_b.finish()) as ArrayRef,
                ],
            )
            .map_err(|e| {
                Diagnostic::error("Failed to build table list batch.").with_detail(e.to_string())
            })?;
            if batch.num_rows() > 0 {
                let _ = io.output.send(batch).await;
            }
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::connections::{Connection, Driver, PoolConfig};
    use crate::nodes::testing::collect;
    use arrow_array::{Int64Array, StringArray};

    #[tokio::test]
    async fn lists_tables_from_sqlite_database() {
        let dir = tempfile::tempdir().expect("tmp");
        let db_path = dir.path().join("meta.db");
        let opts = sqlx::sqlite::SqliteConnectOptions::new()
            .filename(&db_path)
            .create_if_missing(true);
        let pool = sqlx::SqlitePool::connect_with(opts).await.expect("connect");
        sqlx::query("CREATE TABLE orders (id INTEGER, total REAL)")
            .execute(&pool)
            .await
            .expect("create orders");
        sqlx::query("CREATE TABLE users (id INTEGER, email TEXT, name TEXT)")
            .execute(&pool)
            .await
            .expect("create users");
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

        let cfg = GetTableNamesConfig {
            connection: Some(ConnectionRef::Resolved(Box::new(conn))),
            host: None,
            port: None,
            database: None,
            user: None,
            password: None,
            sslmode: None,
            schema_name: None,
            table_name_field: default_table_name_field(),
            schema_field: default_schema_field(),
        };
        let out = collect(GetTableNames::build(cfg).expect("build"), vec![])
            .await
            .expect("run");
        assert_eq!(out[0].num_rows(), 2);
        let tbls = out[0]
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("tbls");
        let cnts = out[0]
            .column(2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("cnts");
        assert_eq!(tbls.value(0), "orders");
        assert_eq!(cnts.value(0), 2);
        assert_eq!(tbls.value(1), "users");
        assert_eq!(cnts.value(1), 3);
    }
}
