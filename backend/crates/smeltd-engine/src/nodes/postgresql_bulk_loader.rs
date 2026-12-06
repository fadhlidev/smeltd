//! `postgresql_bulk_loader`: bulk loads incoming records into a PostgreSQL
//! table via binary `COPY ... FROM STDIN (FORMAT BINARY)`, passing loaded
//! records downstream unchanged.
//!
//! ```yaml
//! - id: pg_bulk
//!   type: postgresql_bulk_loader
//!   connection: warehouse          # or inline host/port/database/user/password
//!   schema: analytics
//!   table: events
//!   load_action: insert            # insert (default) or truncate
//!   fields:
//!     - { name: id }
//!     - { name: total, column: amount }
//! ```

use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::Diagnostic;

use super::postgres::SslMode;
use super::postgres::fields::FieldColumn;
use super::table_output::{TableOutput, TableOutputConfig};
use crate::connections::ConnectionRef;
use crate::pipeline::Node;
use crate::registry::{Category, NodeSpec};

/// Node type marker.
pub struct PostgresqlBulkLoader;

/// How [`PostgresqlBulkLoader`] loads rows into the target table.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum PgLoadAction {
    /// Append rows via binary `COPY` (default).
    #[default]
    Insert,
    /// Empty the target table inside the same transaction before binary `COPY`.
    Truncate,
}

/// Config of [`PostgresqlBulkLoader`]. Its `Debug` hides the password.
#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct PostgresqlBulkLoaderConfig {
    /// Target PostgreSQL connection (`connections/<name>.yaml`). Leave out to
    /// supply inline PostgreSQL login keys instead.
    #[serde(default)]
    pub connection: Option<ConnectionRef>,
    /// PostgreSQL host (without `connection`).
    #[serde(default)]
    pub host: Option<String>,
    /// PostgreSQL port; 5432 when omitted.
    #[serde(default)]
    pub port: Option<u16>,
    /// PostgreSQL database name (without `connection`).
    #[serde(default)]
    pub database: Option<String>,
    /// PostgreSQL username (without `connection`).
    #[serde(default)]
    pub user: Option<String>,
    /// PostgreSQL password (use `${secret:NAME}`).
    #[serde(default)]
    pub password: Option<String>,
    /// PostgreSQL SSL mode.
    #[serde(default)]
    pub sslmode: Option<SslMode>,
    /// Optional schema qualifying `table`.
    #[serde(default)]
    pub schema: Option<String>,
    /// Target table name.
    pub table: String,
    /// Bulk load action (`insert` or `truncate`, default `insert`).
    #[serde(default)]
    pub load_action: PgLoadAction,
    /// Optional field-to-column mapping. Leave out to load every incoming field.
    #[serde(default)]
    pub fields: Option<Vec<FieldColumn>>,
}

impl std::fmt::Debug for PostgresqlBulkLoaderConfig {
    /// Prints every field except `password`.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PostgresqlBulkLoaderConfig")
            .field("connection", &self.connection)
            .field("host", &self.host)
            .field("port", &self.port)
            .field("database", &self.database)
            .field("user", &self.user)
            .field("password", &self.password.as_ref().map(|_| "***"))
            .field("sslmode", &self.sslmode)
            .field("schema", &self.schema)
            .field("table", &self.table)
            .field("load_action", &self.load_action)
            .field("fields", &self.fields)
            .finish()
    }
}

impl NodeSpec for PostgresqlBulkLoader {
    const TYPE: &'static str = "postgresql_bulk_loader";
    const CATEGORY: Category = Category::Output;
    const ICON: &'static str = "database-zap";
    const SINGLE_COPY: bool = true;
    type Config = PostgresqlBulkLoaderConfig;
    const DESCRIPTION: &'static str =
        "Bulk loads incoming records into PostgreSQL using binary COPY FROM STDIN.";
    const EXAMPLE: &'static str = r#"- id: pg_bulk
  type: postgresql_bulk_loader
  connection: warehouse
  table: events
  load_action: insert
"#;

    /// Delegates directly to [`TableOutput`], which streams Arrow batches into
    /// PostgreSQL via binary `COPY FROM STDIN` inside a single transaction.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        TableOutput::build(TableOutputConfig {
            connection: config.connection,
            host: config.host,
            port: config.port,
            database: config.database,
            user: config.user,
            password: config.password,
            sslmode: config.sslmode,
            schema: config.schema,
            table: config.table,
            truncate: config.load_action == PgLoadAction::Truncate,
            fields: config.fields,
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
    use serde_json::json;

    use super::*;
    use crate::nodes::testing::{collect, config};
    use crate::nodes::testservers::{LiteFile, texts};

    /// Config validation catches missing connection and blank table name.
    #[test]
    fn checks_config() {
        for bad in [
            json!({ "table": "t" }),
            json!({ "connection": "pg", "table": " " }),
        ] {
            let cfg: PostgresqlBulkLoaderConfig = config(bad);
            assert!(PostgresqlBulkLoader::build(cfg).is_err());
        }
    }

    /// Loads records with `insert` and `truncate` actions through `TableOutput`.
    #[tokio::test]
    async fn bulk_loads_insert_and_truncate() {
        let lite = LiteFile::new("pg_bulk", "t", "CREATE TABLE t (id INTEGER, name TEXT)").await;
        let batch = RecordBatch::try_from_iter([
            ("id", Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef),
            (
                "name",
                Arc::new(StringArray::from(vec!["a", "b"])) as ArrayRef,
            ),
        ])
        .expect("batch");

        let node = PostgresqlBulkLoader::build(config(json!({
            "connection": lite.server.connection,
            "table": "t",
            "load_action": "insert"
        })))
        .expect("build");
        let out = collect(node, vec![batch.clone()]).await.expect("insert");
        assert_eq!(out.len(), 1);

        let node = PostgresqlBulkLoader::build(config(json!({
            "connection": lite.server.connection,
            "table": "t",
            "load_action": "truncate"
        })))
        .expect("build truncate");
        let _ = collect(node, vec![batch]).await.expect("truncate");
        let rows = texts(&lite.server, "SELECT name FROM t ORDER BY id").await;
        assert_eq!(rows, vec!["a", "b"]);
    }
}
