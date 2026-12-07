//! `query_metadata_from_a_database`: retrieves full column-level metadata
//! (`schema`, `table`, `column`, `type_name`, `value_type`) from a configured
//! database connection.
//!
//! ```yaml
//! - id: db_meta
//!   type: query_metadata_from_a_database
//!   connection: analytics_db
//! ```

use std::sync::Arc;

use arrow_array::builder::StringBuilder;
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
pub struct QueryMetadataFromADatabase;

/// Config of [`QueryMetadataFromADatabase`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct QueryMetadataFromADatabaseConfig {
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
    /// Optional schema filter (exact match).
    #[serde(default)]
    pub schema_name: Option<String>,
    /// Optional table filter (exact match).
    #[serde(default)]
    pub table_name: Option<String>,
}

impl NodeSpec for QueryMetadataFromADatabase {
    const TYPE: &'static str = "query_metadata_from_a_database";
    const CATEGORY: Category = Category::Input;
    const ICON: &'static str = "database-zap";
    type Config = QueryMetadataFromADatabaseConfig;
    const DESCRIPTION: &'static str = "Retrieves full table and column metadata (schema, table, column, native type, Smeltd type) from a database connection.";
    const EXAMPLE: &'static str = r#"- id: db_meta
  type: query_metadata_from_a_database
  connection: analytics_db
"#;

    /// Validates connection or inline PostgreSQL login keys.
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
            table_filter: config.table_name,
        }))
    }
}

/// Runnable `query_metadata_from_a_database` node.
struct Runner {
    /// Validated DB connection source.
    source: Source,
    /// Optional schema filter.
    schema_filter: Option<String>,
    /// Optional table filter.
    table_filter: Option<String>,
}

impl Node for Runner {
    /// Introspects database columns and emits one record per column.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let mut sch_b = StringBuilder::new();
            let mut tbl_b = StringBuilder::new();
            let mut col_b = StringBuilder::new();
            let mut raw_t_b = StringBuilder::new();
            let mut vt_b = StringBuilder::new();
            let mut count = 0usize;

            match &self.source {
                Source::Named(name) => return Err(db_source::not_read(name)),
                Source::Connection(c) => {
                    let db = Database::open(c)?;
                    for col in db.columns().await? {
                        if let Some(sf) = &self.schema_filter
                            && col.schema != *sf
                        {
                            continue;
                        }
                        if let Some(tf) = &self.table_filter
                            && col.table != *tf
                        {
                            continue;
                        }
                        sch_b.append_value(&col.schema);
                        tbl_b.append_value(&col.table);
                        col_b.append_value(&col.column);
                        raw_t_b.append_value(&col.type_name);
                        vt_b.append_option(col.value_type.map(|v| format!("{v:?}")));
                        count += 1;
                    }
                }
                Source::Login(server) => {
                    let mut conn = server.connect().await?;
                    let rows: Vec<(String, String, String, String)> = sqlx::query_as(
                        "SELECT table_schema::text, table_name::text, column_name::text, udt_name::text \
                         FROM information_schema.columns \
                         WHERE table_schema NOT IN ('pg_catalog', 'information_schema') \
                         ORDER BY table_schema, table_name, ordinal_position",
                    )
                    .fetch_all(&mut conn)
                    .await
                    .map_err(|e| {
                        Diagnostic::error("Failed to query PostgreSQL metadata.")
                            .with_detail(e.to_string())
                    })?;
                    for (sch, tbl, col, udt) in rows {
                        if let Some(sf) = &self.schema_filter
                            && sch != *sf
                        {
                            continue;
                        }
                        if let Some(tf) = &self.table_filter
                            && tbl != *tf
                        {
                            continue;
                        }
                        sch_b.append_value(sch);
                        tbl_b.append_value(tbl);
                        col_b.append_value(col);
                        raw_t_b.append_value(udt);
                        vt_b.append_null();
                        count += 1;
                    }
                }
            }

            if count == 0 {
                return Ok(());
            }
            let schema = Arc::new(Schema::new(vec![
                Field::new("schema", DataType::Utf8, false),
                Field::new("table", DataType::Utf8, false),
                Field::new("column", DataType::Utf8, false),
                Field::new("type_name", DataType::Utf8, false),
                Field::new("value_type", DataType::Utf8, true),
            ]));
            let batch = RecordBatch::try_new(
                schema,
                vec![
                    Arc::new(sch_b.finish()) as ArrayRef,
                    Arc::new(tbl_b.finish()) as ArrayRef,
                    Arc::new(col_b.finish()) as ArrayRef,
                    Arc::new(raw_t_b.finish()) as ArrayRef,
                    Arc::new(vt_b.finish()) as ArrayRef,
                ],
            )
            .map_err(|e| {
                Diagnostic::error("Failed to build database metadata batch.")
                    .with_detail(e.to_string())
            })?;
            let _ = io.output.send(batch).await;
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use arrow_array::StringArray;

    use super::*;
    use crate::connections::{Connection, Driver, PoolConfig};
    use crate::nodes::testing::collect;

    #[tokio::test]
    async fn queries_column_metadata_from_sqlite() {
        let dir = tempfile::tempdir().expect("tmp");
        let db_path = dir.path().join("m.db");
        let opts = sqlx::sqlite::SqliteConnectOptions::new()
            .filename(&db_path)
            .create_if_missing(true);
        let pool = sqlx::SqlitePool::connect_with(opts).await.expect("connect");
        sqlx::query("CREATE TABLE items (id INTEGER, sku TEXT)")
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

        let cfg = QueryMetadataFromADatabaseConfig {
            connection: Some(ConnectionRef::Resolved(Box::new(conn))),
            host: None,
            port: None,
            database: None,
            user: None,
            password: None,
            sslmode: None,
            schema_name: None,
            table_name: Some("items".to_string()),
        };
        let out = collect(
            QueryMetadataFromADatabase::build(cfg).expect("build"),
            vec![],
        )
        .await
        .expect("run");
        assert_eq!(out[0].num_rows(), 2);
        let cols = out[0]
            .column(2)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("str");
        assert_eq!(cols.value(0), "id");
        assert_eq!(cols.value(1), "sku");
    }
}
