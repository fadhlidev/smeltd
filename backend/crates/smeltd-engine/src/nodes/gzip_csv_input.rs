//! `gzip_csv_input`: streams records directly from a GZIP-compressed CSV file
//! (`.csv.gz`) without unpacking to disk.
//!
//! ```yaml
//! - id: read_gz
//!   type: gzip_csv_input
//!   file: data/events.csv.gz
//!   header: true
//!   fields:
//!     - { name: id, type: integer }
//!     - { name: status }
//! ```

use std::fs::File;
use std::io::BufReader;
use std::path::PathBuf;
use std::sync::Arc;

use arrow_csv::ReaderBuilder;
use arrow_schema::{DataType, Field, Schema};
use flate2::read::GzDecoder;
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath, ValueType};

use crate::pipeline::{BATCH_ROWS, Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};

/// Node type marker.
pub struct GzipCsvInput;

/// One column specification in [`GzipCsvInputConfig`].
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct GzipCsvField {
    /// Column name.
    pub name: String,
    /// Optional Smeltd value type (default `string`).
    #[serde(default = "default_value_type")]
    pub r#type: ValueType,
}

/// Default field type (`string`).
fn default_value_type() -> ValueType {
    ValueType::String
}

/// Config of [`GzipCsvInput`].
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct GzipCsvInputConfig {
    /// Path to the `.csv.gz` file (relative to the definition folder).
    pub file: String,
    /// Whether the first line is a header row (default `true`).
    #[serde(default = "default_header")]
    pub header: bool,
    /// Single-byte column delimiter (default `","`).
    #[serde(default = "default_delimiter")]
    pub delimiter: String,
    /// Column definitions in file order.
    pub fields: Vec<GzipCsvField>,
}

/// Default `header: true`.
fn default_header() -> bool {
    true
}

/// Default `delimiter: ","`.
fn default_delimiter() -> String {
    ",".to_string()
}

impl NodeSpec for GzipCsvInput {
    const TYPE: &'static str = "gzip_csv_input";
    const CATEGORY: Category = Category::Input;
    const ICON: &'static str = "file-archive";
    type Config = GzipCsvInputConfig;
    const DESCRIPTION: &'static str =
        "Streams delimited records directly from a GZIP-compressed CSV file (`.csv.gz`).";
    const EXAMPLE: &'static str = r#"- id: read_gz
  type: gzip_csv_input
  file: data/events.csv.gz
  header: true
  fields:
    - { name: id, type: integer }
    - { name: status }
"#;

    /// Validates `file`, single-byte `delimiter`, and non-empty `fields`.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        if config.file.trim().is_empty() {
            return Err(
                Diagnostic::error("`file` must not be blank.").at_path(KeyPath::root().key("file"))
            );
        }
        if config.delimiter.len() != 1 {
            return Err(
                Diagnostic::error("`delimiter` must be a single ASCII byte.")
                    .at_path(KeyPath::root().key("delimiter")),
            );
        }
        if config.fields.is_empty() {
            return Err(
                Diagnostic::error("`fields` must contain at least one column.")
                    .at_path(KeyPath::root().key("fields")),
            );
        }
        Ok(Box::new(Runner { config }))
    }
}

/// Maps a Smeltd [`ValueType`] to its Arrow [`DataType`] for CSV decoding.
fn arrow_type(vt: ValueType) -> DataType {
    match vt {
        ValueType::Integer => DataType::Int64,
        ValueType::Number => DataType::Float64,
        ValueType::Boolean => DataType::Boolean,
        _ => DataType::Utf8,
    }
}

/// Runnable `gzip_csv_input` node.
struct Runner {
    /// Validated config.
    config: GzipCsvInputConfig,
}

impl Node for Runner {
    /// Decompresses and streams Arrow record batches from the `.csv.gz` file.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let path = PathBuf::from(io.vars.place(&self.config.file, None)?.shown());
            let file = File::open(&path).map_err(|e| {
                Diagnostic::error(format!("Cannot open \"{}\": {e}", path.display()))
            })?;
            let decoder = GzDecoder::new(BufReader::new(file));

            let fields: Vec<Field> = self
                .config
                .fields
                .iter()
                .map(|f| Field::new(&f.name, arrow_type(f.r#type), true))
                .collect();
            let schema = Arc::new(Schema::new(fields));
            let delim = self.config.delimiter.as_bytes()[0];

            let reader = ReaderBuilder::new(schema)
                .with_header(self.config.header)
                .with_delimiter(delim)
                .with_batch_size(BATCH_ROWS)
                .build(decoder)
                .map_err(|e| {
                    Diagnostic::error(format!(
                        "Failed to open GZIP CSV reader for \"{}\": {e}",
                        path.display()
                    ))
                })?;

            for batch_res in reader {
                if io.env.cancel.is_cancelled() {
                    break;
                }
                let batch = batch_res.map_err(|e| {
                    Diagnostic::error(format!(
                        "Failed reading GZIP CSV \"{}\": {e}",
                        path.display()
                    ))
                })?;
                if batch.num_rows() > 0 && !io.output.send(batch).await {
                    break;
                }
            }
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::nodes::testing::{collect, config};
    use arrow_array::{Int64Array, StringArray};
    use flate2::Compression;
    use flate2::write::GzEncoder;
    use serde_json::json;
    use std::io::Write as _;

    #[tokio::test]
    async fn streams_gzipped_csv_records() {
        let dir = tempfile::tempdir().expect("tmp");
        let path = dir.path().join("events.csv.gz");
        let mut enc = GzEncoder::new(File::create(&path).expect("create"), Compression::default());
        enc.write_all(b"id,status\n1,active\n2,closed\n")
            .expect("write");
        enc.finish().expect("finish");

        let cfg: GzipCsvInputConfig = config(json!({
            "file": path.display().to_string(),
            "header": true,
            "fields": [
                { "name": "id", "type": "integer" },
                { "name": "status" }
            ]
        }));
        let out = collect(GzipCsvInput::build(cfg).expect("build"), vec![])
            .await
            .expect("run");
        assert_eq!(out[0].num_rows(), 2);
        let ids = out[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("i64");
        let statuses = out[0]
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("str");
        assert_eq!(ids.value(0), 1);
        assert_eq!(statuses.value(0), "active");
        assert_eq!(ids.value(1), 2);
        assert_eq!(statuses.value(1), "closed");
    }
}
