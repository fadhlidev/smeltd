//! `sql_file_output`: writes incoming records as SQL `INSERT INTO ... VALUES (...);`
//! statements to a `.sql` file, with optional `TRUNCATE TABLE` and `CREATE TABLE` DDL.
//!
//! ```yaml
//! - id: dump_sql
//!   type: sql_file_output
//!   file: out/orders.sql
//!   table: orders
//! ```

use std::fmt::Write as _;
use std::io::Write as _;
use std::path::PathBuf;

use arrow_array::Array;
use arrow_cast::display::array_value_to_string;
use arrow_schema::DataType;
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};

/// Node type marker.
pub struct SqlFileOutput;

/// Config of [`SqlFileOutput`].
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SqlFileOutputConfig {
    /// Destination `.sql` file path.
    pub file: String,
    /// Target SQL table name.
    pub table: String,
    /// Optional target SQL schema prefix.
    #[serde(default)]
    pub schema: Option<String>,
    /// Emit a `CREATE TABLE IF NOT EXISTS` statement before inserts (default `false`).
    #[serde(default)]
    pub create_table: bool,
    /// Emit a `TRUNCATE TABLE` statement before inserts (default `false`).
    #[serde(default)]
    pub truncate: bool,
}

impl NodeSpec for SqlFileOutput {
    const TYPE: &'static str = "sql_file_output";
    const CATEGORY: Category = Category::Output;
    const ICON: &'static str = "file-code-2";
    type Config = SqlFileOutputConfig;
    const DESCRIPTION: &'static str = "Writes incoming records as SQL INSERT statements (with optional CREATE/TRUNCATE DDL) to a `.sql` file.";
    const EXAMPLE: &'static str = r#"- id: dump_sql
  type: sql_file_output
  file: out/orders.sql
  table: orders
"#;

    /// Validates non-blank `file` and `table`.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        if config.file.trim().is_empty() {
            return Err(
                Diagnostic::error("`file` must not be blank.").at_path(KeyPath::root().key("file"))
            );
        }
        if config.table.trim().is_empty() {
            return Err(Diagnostic::error("`table` must not be blank.")
                .at_path(KeyPath::root().key("table")));
        }
        Ok(Box::new(Runner { config }))
    }
}

/// Quotes a SQL identifier safely with double quotes.
fn quote_ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// Maps an Arrow [`DataType`] to standard SQL column DDL type.
fn sql_col_type(dt: &DataType) -> &'static str {
    match dt {
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 => "BIGINT",
        DataType::Float32 | DataType::Float64 | DataType::Decimal128(_, _) => "DOUBLE PRECISION",
        DataType::Boolean => "BOOLEAN",
        DataType::Date32 | DataType::Date64 => "DATE",
        DataType::Timestamp(_, _) => "TIMESTAMP",
        _ => "TEXT",
    }
}

/// Formats one Arrow cell as a SQL literal (`NULL`, number, boolean, or `'...'`).
fn format_sql_literal(col: &dyn Array, row: usize) -> String {
    if col.is_null(row) {
        return "NULL".to_string();
    }
    let s = array_value_to_string(col, row).unwrap_or_default();
    match col.data_type() {
        DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64
        | DataType::Float32
        | DataType::Float64
        | DataType::Decimal128(_, _) => s,
        DataType::Boolean => {
            if s.eq_ignore_ascii_case("true") {
                "TRUE".to_string()
            } else {
                "FALSE".to_string()
            }
        }
        _ => format!("'{}'", s.replace('\'', "''")),
    }
}

/// Runnable `sql_file_output` node.
struct Runner {
    /// Validated config.
    config: SqlFileOutputConfig,
}

impl Node for Runner {
    /// Streams incoming records into SQL INSERT statements on disk.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let path = PathBuf::from(io.vars.place(&self.config.file, None)?.shown());
            if let Some(parent) = path.parent()
                && !parent.as_os_str().is_empty()
            {
                std::fs::create_dir_all(parent).map_err(|e| {
                    Diagnostic::error(format!(
                        "Cannot create directory \"{}\": {e}",
                        parent.display()
                    ))
                })?;
            }

            let qualified = match &self.config.schema {
                Some(s) if !s.trim().is_empty() => {
                    format!("{}.{}", quote_ident(s), quote_ident(&self.config.table))
                }
                _ => quote_ident(&self.config.table),
            };

            let mut file = std::fs::File::create(&path).map_err(|e| {
                Diagnostic::error(format!("Cannot create \"{}\": {e}", path.display()))
            })?;
            let mut header_written = false;

            while let Some(batch) = io.input.recv().await {
                if io.env.cancel.is_cancelled() {
                    break;
                }
                let schema = batch.schema();
                let mut buf = String::new();

                if !header_written {
                    if self.config.create_table {
                        let defs: Vec<String> = schema
                            .fields()
                            .iter()
                            .map(|f| {
                                format!("{} {}", quote_ident(f.name()), sql_col_type(f.data_type()))
                            })
                            .collect();
                        let _ = writeln!(
                            buf,
                            "CREATE TABLE IF NOT EXISTS {qualified} ({});",
                            defs.join(", ")
                        );
                    }
                    if self.config.truncate {
                        let _ = writeln!(buf, "TRUNCATE TABLE {qualified};");
                    }
                    header_written = true;
                }

                let cols_sql: Vec<String> = schema
                    .fields()
                    .iter()
                    .map(|f| quote_ident(f.name()))
                    .collect();
                let col_list = cols_sql.join(", ");

                for row in 0..batch.num_rows() {
                    let vals: Vec<String> = batch
                        .columns()
                        .iter()
                        .map(|c| format_sql_literal(c.as_ref(), row))
                        .collect();
                    let _ = writeln!(
                        buf,
                        "INSERT INTO {qualified} ({col_list}) VALUES ({});",
                        vals.join(", ")
                    );
                }
                file.write_all(buf.as_bytes()).map_err(|e| {
                    Diagnostic::error(format!("Cannot write \"{}\": {e}", path.display()))
                })?;
                let _ = io.output.send(batch).await;
            }
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{BooleanArray, Int64Array, RecordBatch, StringArray};
    use arrow_schema::{DataType, Field, Schema};
    use serde_json::json;

    use super::*;
    use crate::nodes::testing::{collect, config};

    #[tokio::test]
    async fn writes_escaped_sql_inserts_and_ddl() {
        let dir = tempfile::tempdir().expect("tmp");
        let path = dir.path().join("orders.sql");
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("note", DataType::Utf8, true),
            Field::new("ok", DataType::Boolean, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![1, 2])),
                Arc::new(StringArray::from(vec![Some("O'Brien"), None])),
                Arc::new(BooleanArray::from(vec![true, false])),
            ],
        )
        .expect("batch");

        let cfg: SqlFileOutputConfig = config(json!({
            "file": path.display().to_string(),
            "table": "orders",
            "create_table": true,
            "truncate": true
        }));
        collect(SqlFileOutput::build(cfg).expect("build"), vec![batch])
            .await
            .expect("run");

        let sql = std::fs::read_to_string(&path).expect("read");
        assert!(sql.contains("CREATE TABLE IF NOT EXISTS \"orders\""));
        assert!(sql.contains("TRUNCATE TABLE \"orders\";"));
        assert!(sql.contains("VALUES (1, 'O''Brien', TRUE);"));
        assert!(sql.contains("VALUES (2, NULL, FALSE);"));
    }
}
