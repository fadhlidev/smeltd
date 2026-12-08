//! `avro_output` and `avro_input`: Apache Avro Object Container File (OCF)
//! writer and reader converting cleanly between Arrow [`RecordBatch`]es and
//! Avro records.

use std::fs::File;
use std::io::BufReader;
use std::path::PathBuf;
use std::sync::Arc;

use apache_avro::types::{Record as AvroRecord, Value as AvroValue};
use apache_avro::{Reader as AvroReader, Schema as AvroSchema, Writer as AvroWriter};
use arrow_array::builder::{BooleanBuilder, Float64Builder, Int64Builder, StringBuilder};
use arrow_array::{Array, ArrayRef, BooleanArray, Float64Array, Int64Array, RecordBatch};
use arrow_cast::display::array_value_to_string;
use arrow_schema::{DataType, Field, Schema};
use schemars::JsonSchema;
use serde::Deserialize;
use serde_json::json;
use smeltd_core::{Diagnostic, KeyPath};

use crate::pipeline::{BATCH_ROWS, Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};

/// `avro_output` node type marker.
pub struct AvroOutput;

/// Config of [`AvroOutput`].
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct AvroOutputConfig {
    /// Destination `.avro` file path.
    pub file: String,
    /// Avro record schema name (default `"smeltd_record"`).
    #[serde(default = "default_record_name")]
    pub record_name: String,
}

/// Default Avro record name.
fn default_record_name() -> String {
    "smeltd_record".to_string()
}

impl NodeSpec for AvroOutput {
    const TYPE: &'static str = "avro_output";
    const CATEGORY: Category = Category::Output;
    const ICON: &'static str = "file-output";
    type Config = AvroOutputConfig;
    const DESCRIPTION: &'static str =
        "Writes incoming record batches to an Apache Avro Object Container File (`.avro`).";
    const EXAMPLE: &'static str = r#"- id: write_avro
  type: avro_output
  file: out/events.avro
  record_name: event
"#;

    /// Validates non-blank `file`.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        if config.file.trim().is_empty() {
            return Err(
                Diagnostic::error("`file` must not be blank.").at_path(KeyPath::root().key("file"))
            );
        }
        Ok(Box::new(AvroOutputRunner { config }))
    }
}

/// Builds an Avro JSON record schema from an Arrow [`Schema`].
fn arrow_to_avro_schema(schema: &Schema, record_name: &str) -> Result<AvroSchema, Diagnostic> {
    let fields: Vec<serde_json::Value> = schema
        .fields()
        .iter()
        .map(|f| {
            let avro_t = match f.data_type() {
                DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 => "long",
                DataType::Float32 | DataType::Float64 => "double",
                DataType::Boolean => "boolean",
                _ => "string",
            };
            json!({ "name": f.name(), "type": ["null", avro_t] })
        })
        .collect();
    let doc = json!({
        "type": "record",
        "name": record_name,
        "fields": fields,
    });
    AvroSchema::parse_str(&doc.to_string())
        .map_err(|e| Diagnostic::error(format!("Failed generating Avro schema: {e}")))
}

/// Converts one Arrow cell into a nullable Avro union [`AvroValue`].
fn cell_to_avro(col: &dyn Array, row: usize) -> AvroValue {
    if col.is_null(row) {
        return AvroValue::Union(0, Box::new(AvroValue::Null));
    }
    let inner = if let Some(a) = col.as_any().downcast_ref::<Int64Array>() {
        AvroValue::Long(a.value(row))
    } else if let Some(a) = col.as_any().downcast_ref::<Float64Array>() {
        AvroValue::Double(a.value(row))
    } else if let Some(a) = col.as_any().downcast_ref::<BooleanArray>() {
        AvroValue::Boolean(a.value(row))
    } else {
        AvroValue::String(array_value_to_string(col, row).unwrap_or_default())
    };
    AvroValue::Union(1, Box::new(inner))
}

/// Runnable `avro_output` node.
struct AvroOutputRunner {
    /// Validated config.
    config: AvroOutputConfig,
}

impl Node for AvroOutputRunner {
    /// Streams incoming batches into an Avro OCF file and forwards them downstream.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let path = PathBuf::from(io.vars.place(&self.config.file, None)?.shown());
            if let Some(parent) = path.parent()
                && !parent.as_os_str().is_empty()
            {
                std::fs::create_dir_all(parent).map_err(|e| {
                    Diagnostic::error(format!("Cannot create \"{}\": {e}", parent.display()))
                })?;
            }

            let mut batches = Vec::new();
            while let Some(b) = io.input.recv().await {
                if io.env.cancel.is_cancelled() {
                    return Ok(());
                }
                let _ = io.output.send(b.clone()).await;
                batches.push(b);
            }
            let Some(first) = batches.first() else {
                return Ok(());
            };

            let avro_schema =
                arrow_to_avro_schema(first.schema().as_ref(), &self.config.record_name)?;
            let file = File::create(&path).map_err(|e| {
                Diagnostic::error(format!("Cannot create \"{}\": {e}", path.display()))
            })?;
            let mut writer = AvroWriter::new(&avro_schema, file)
                .map_err(|e| Diagnostic::error(format!("Failed initializing Avro writer: {e}")))?;

            for batch in &batches {
                let schema = batch.schema();
                for row in 0..batch.num_rows() {
                    let Some(mut rec) = AvroRecord::new(&avro_schema) else {
                        return Err(Diagnostic::error("Avro schema is not a record schema."));
                    };
                    for (ci, f) in schema.fields().iter().enumerate() {
                        rec.put(f.name(), cell_to_avro(batch.column(ci).as_ref(), row));
                    }
                    writer.append_value(rec).map_err(|e| {
                        Diagnostic::error(format!("Failed writing Avro record: {e}"))
                    })?;
                }
            }
            writer
                .flush()
                .map_err(|e| Diagnostic::error(format!("Failed flushing Avro file: {e}")))?;
            Ok(())
        })
    }
}

/// `avro_input` node type marker.
pub struct AvroInput;

/// Config of [`AvroInput`].
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct AvroInputConfig {
    /// Path to the `.avro` file.
    pub file: String,
    /// Optional maximum number of records to emit.
    #[serde(default)]
    pub limit: Option<usize>,
}

impl NodeSpec for AvroInput {
    const TYPE: &'static str = "avro_input";
    const CATEGORY: Category = Category::Input;
    const ICON: &'static str = "file-input";
    type Config = AvroInputConfig;
    const DESCRIPTION: &'static str =
        "Reads an Apache Avro Object Container File (`.avro`) and emits typed record batches.";
    const EXAMPLE: &'static str = r#"- id: read_avro
  type: avro_input
  file: data/events.avro
"#;

    /// Validates non-blank `file`.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        if config.file.trim().is_empty() {
            return Err(
                Diagnostic::error("`file` must not be blank.").at_path(KeyPath::root().key("file"))
            );
        }
        Ok(Box::new(AvroInputRunner { config }))
    }
}

/// Unwraps a nullable Avro union value.
fn unwrap_avro(v: &AvroValue) -> &AvroValue {
    match v {
        AvroValue::Union(_, inner) => unwrap_avro(inner),
        other => other,
    }
}

/// Maps an Avro field [`AvroSchema`] to its Arrow [`DataType`].
fn avro_field_arrow_type(s: &AvroSchema) -> DataType {
    match s {
        AvroSchema::Int | AvroSchema::Long => DataType::Int64,
        AvroSchema::Float | AvroSchema::Double => DataType::Float64,
        AvroSchema::Boolean => DataType::Boolean,
        AvroSchema::Union(u) => u
            .variants()
            .iter()
            .find(|v| !matches!(v, AvroSchema::Null))
            .map(avro_field_arrow_type)
            .unwrap_or(DataType::Utf8),
        _ => DataType::Utf8,
    }
}

/// Runnable `avro_input` node.
struct AvroInputRunner {
    /// Validated config.
    config: AvroInputConfig,
}

impl Node for AvroInputRunner {
    /// Decodes Avro OCF records and emits Arrow [`RecordBatch`]es.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let path = PathBuf::from(io.vars.place(&self.config.file, None)?.shown());
            let file = File::open(&path).map_err(|e| {
                Diagnostic::error(format!("Cannot open \"{}\": {e}", path.display()))
            })?;
            let reader = AvroReader::new(BufReader::new(file)).map_err(|e| {
                Diagnostic::error(format!("Invalid Avro file \"{}\": {e}", path.display()))
            })?;

            let field_specs: Vec<(String, DataType)> = match reader.writer_schema() {
                AvroSchema::Record(r) => r
                    .fields
                    .iter()
                    .map(|f| (f.name.clone(), avro_field_arrow_type(&f.schema)))
                    .collect(),
                _ => vec![("value".to_string(), DataType::Utf8)],
            };
            let arrow_schema = Arc::new(Schema::new(
                field_specs
                    .iter()
                    .map(|(n, dt)| Field::new(n, dt.clone(), true))
                    .collect::<Vec<_>>(),
            ));

            let mut rows: Vec<Vec<(String, AvroValue)>> = Vec::new();
            for item in reader {
                if io.env.cancel.is_cancelled() {
                    return Ok(());
                }
                if self.config.limit.is_some_and(|lim| rows.len() >= lim) {
                    break;
                }
                let val = item
                    .map_err(|e| Diagnostic::error(format!("Failed decoding Avro record: {e}")))?;
                match val {
                    AvroValue::Record(fields) => rows.push(fields),
                    other => rows.push(vec![("value".to_string(), other)]),
                }
            }

            for chunk in rows.chunks(BATCH_ROWS) {
                let mut cols: Vec<ArrayRef> = Vec::with_capacity(field_specs.len());
                for (name, dt) in &field_specs {
                    match dt {
                        DataType::Int64 => {
                            let mut b = Int64Builder::with_capacity(chunk.len());
                            for rec in chunk {
                                let v = rec
                                    .iter()
                                    .find(|(k, _)| k == name)
                                    .map(|(_, v)| unwrap_avro(v));
                                match v {
                                    Some(AvroValue::Int(i)) => b.append_value(i64::from(*i)),
                                    Some(AvroValue::Long(l)) => b.append_value(*l),
                                    _ => b.append_null(),
                                }
                            }
                            cols.push(Arc::new(b.finish()));
                        }
                        DataType::Float64 => {
                            let mut b = Float64Builder::with_capacity(chunk.len());
                            for rec in chunk {
                                let v = rec
                                    .iter()
                                    .find(|(k, _)| k == name)
                                    .map(|(_, v)| unwrap_avro(v));
                                match v {
                                    Some(AvroValue::Float(f)) => b.append_value(f64::from(*f)),
                                    Some(AvroValue::Double(d)) => b.append_value(*d),
                                    _ => b.append_null(),
                                }
                            }
                            cols.push(Arc::new(b.finish()));
                        }
                        DataType::Boolean => {
                            let mut b = BooleanBuilder::with_capacity(chunk.len());
                            for rec in chunk {
                                let v = rec
                                    .iter()
                                    .find(|(k, _)| k == name)
                                    .map(|(_, v)| unwrap_avro(v));
                                match v {
                                    Some(AvroValue::Boolean(flag)) => b.append_value(*flag),
                                    _ => b.append_null(),
                                }
                            }
                            cols.push(Arc::new(b.finish()));
                        }
                        _ => {
                            let mut b = StringBuilder::new();
                            for rec in chunk {
                                let v = rec
                                    .iter()
                                    .find(|(k, _)| k == name)
                                    .map(|(_, v)| unwrap_avro(v));
                                match v {
                                    Some(AvroValue::Null) | None => b.append_null(),
                                    Some(AvroValue::String(s)) => b.append_value(s),
                                    Some(other) => b.append_value(format!("{other:?}")),
                                }
                            }
                            cols.push(Arc::new(b.finish()));
                        }
                    }
                }
                let batch = RecordBatch::try_new(Arc::clone(&arrow_schema), cols).map_err(|e| {
                    Diagnostic::error("Failed building Arrow batch from Avro.")
                        .with_detail(e.to_string())
                })?;
                if !io.output.send(batch).await {
                    break;
                }
            }
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use arrow_array::{BooleanArray, Float64Array, Int64Array, StringArray};

    use super::*;
    use crate::nodes::testing::{collect, config};

    #[tokio::test]
    async fn round_trips_avro_output_and_avro_input() {
        let dir = tempfile::tempdir().expect("tmp");
        let path = dir.path().join("events.avro");
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("amount", DataType::Float64, true),
            Field::new("active", DataType::Boolean, true),
            Field::new("label", DataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![Some(1), Some(2)])),
                Arc::new(Float64Array::from(vec![Some(19.5), None])),
                Arc::new(BooleanArray::from(vec![Some(true), Some(false)])),
                Arc::new(StringArray::from(vec![Some("ok"), None])),
            ],
        )
        .expect("batch");

        let w_cfg: AvroOutputConfig = config(json!({ "file": path.display().to_string() }));
        collect(
            AvroOutput::build(w_cfg).expect("build"),
            vec![batch.clone()],
        )
        .await
        .expect("write");

        let r_cfg: AvroInputConfig = config(json!({ "file": path.display().to_string() }));
        let read = collect(AvroInput::build(r_cfg).expect("build"), vec![])
            .await
            .expect("read");
        assert_eq!(read.len(), 1);
        assert_eq!(read[0], batch);
    }
}
