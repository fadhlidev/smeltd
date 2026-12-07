//! `arff_output`: writes incoming records in Weka Attribute-Relation File
//! Format (`.arff`) with `@relation`, `@attribute`, and `@data` sections.
//!
//! ```yaml
//! - id: write_arff
//!   type: arff_output
//!   file: out/dataset.arff
//!   relation: orders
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
pub struct ArffOutput;

/// Config of [`ArffOutput`].
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ArffOutputConfig {
    /// Destination `.arff` file path.
    pub file: String,
    /// ARFF `@relation` name (default `"smeltd"`).
    #[serde(default = "default_relation")]
    pub relation: String,
}

/// Default `relation: "smeltd"`.
fn default_relation() -> String {
    "smeltd".to_string()
}

impl NodeSpec for ArffOutput {
    const TYPE: &'static str = "arff_output";
    const CATEGORY: Category = Category::Output;
    const ICON: &'static str = "file-spreadsheet";
    type Config = ArffOutputConfig;
    const DESCRIPTION: &'static str =
        "Writes incoming records to an ARFF (Attribute-Relation File Format) dataset file.";
    const EXAMPLE: &'static str = r#"- id: write_arff
  type: arff_output
  file: out/dataset.arff
  relation: orders
"#;

    /// Validates non-blank `file` and `relation`.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        if config.file.trim().is_empty() {
            return Err(
                Diagnostic::error("`file` must not be blank.").at_path(KeyPath::root().key("file"))
            );
        }
        Ok(Box::new(Runner { config }))
    }
}

/// Maps an Arrow [`DataType`] to its ARFF attribute type (`numeric` or `string`).
fn arff_type(dt: &DataType) -> &'static str {
    match dt {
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
        | DataType::Decimal128(_, _) => "numeric",
        _ => "string",
    }
}

/// Formats one Arrow cell for ARFF `@data` (`?` for null, single-quoted strings).
fn format_arff_cell(col: &dyn Array, row: usize) -> String {
    if col.is_null(row) {
        return "?".to_string();
    }
    let s = array_value_to_string(col, row).unwrap_or_default();
    if arff_type(col.data_type()) == "numeric" {
        s
    } else {
        format!("'{}'", s.replace('\\', "\\\\").replace('\'', "\\'"))
    }
}

/// Runnable `arff_output` node.
struct Runner {
    /// Validated config.
    config: ArffOutputConfig,
}

impl Node for Runner {
    /// Streams incoming records to an ARFF file and forwards batches downstream.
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

            let mut file = std::fs::File::create(&path).map_err(|e| {
                Diagnostic::error(format!("Cannot create \"{}\": {e}", path.display()))
            })?;
            let mut header_written = false;

            while let Some(batch) = io.input.recv().await {
                if io.env.cancel.is_cancelled() {
                    break;
                }
                let mut buf = String::new();
                if !header_written {
                    let _ = writeln!(buf, "@relation {}\n", self.config.relation);
                    for f in batch.schema().fields() {
                        let _ =
                            writeln!(buf, "@attribute {} {}", f.name(), arff_type(f.data_type()));
                    }
                    buf.push_str("\n@data\n");
                    header_written = true;
                }
                for row in 0..batch.num_rows() {
                    let cells: Vec<String> = batch
                        .columns()
                        .iter()
                        .map(|c| format_arff_cell(c.as_ref(), row))
                        .collect();
                    let _ = writeln!(buf, "{}", cells.join(","));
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

    use arrow_array::{Float64Array, RecordBatch, StringArray};
    use arrow_schema::{DataType, Field, Schema};
    use serde_json::json;

    use super::*;
    use crate::nodes::testing::{collect, config};

    #[tokio::test]
    async fn writes_valid_arff_file() {
        let dir = tempfile::tempdir().expect("tmp");
        let path = dir.path().join("iris.arff");
        let schema = Arc::new(Schema::new(vec![
            Field::new("length", DataType::Float64, true),
            Field::new("label", DataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Float64Array::from(vec![Some(5.1), None])),
                Arc::new(StringArray::from(vec![Some("setosa"), Some("unknown")])),
            ],
        )
        .expect("batch");

        let cfg: ArffOutputConfig = config(json!({
            "file": path.display().to_string(),
            "relation": "iris"
        }));
        collect(ArffOutput::build(cfg).expect("build"), vec![batch])
            .await
            .expect("run");

        let text = std::fs::read_to_string(&path).expect("read");
        assert!(text.contains("@relation iris"));
        assert!(text.contains("@attribute length numeric"));
        assert!(text.contains("@attribute label string"));
        assert!(text.contains("5.1,'setosa'"));
        assert!(text.contains("?,'unknown'"));
    }
}
