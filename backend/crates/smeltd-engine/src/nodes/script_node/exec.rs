//! Execution of scripting nodes (`javascript`, `python_executor`).

use std::sync::Arc;

use arrow_array::{
    ArrayRef, BooleanArray, Float64Array, Int64Array, RecordBatch, StringArray, UInt32Array,
};
use arrow_schema::{DataType, Field, Schema};
use arrow_select::take::take;
use serde_json::{Map, Value};
use smeltd_core::{Diagnostic, KeyPath, ValueType};

use super::{Checked, ScriptField, Source};
use crate::nodes::file_read::{self, arrow_problem};
use crate::pipeline::{Node, NodeFuture, NodeIo, Rejection};
use crate::script::{Language, Script};
use crate::types::{self, Converter, Format};

/// Runnable scripting node for any [`Language`].
pub(super) struct Runner {
    /// Target scripting language.
    language: Language,
    /// Validated configuration.
    spec: Checked,
}

impl Runner {
    /// Creates a script runner for `language` and `spec`.
    pub(super) fn new(language: Language, spec: Checked) -> Self {
        Self { language, spec }
    }
}

impl Node for Runner {
    /// Loads the script and runs it in source mode (no upstream) or per-record transform mode.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let source = load_source(&self.spec, &io).await?;
            let mut script = Script::load(self.language, &source, self.spec.limits).await?;
            if !script.has(&self.spec.function) {
                return Err(Diagnostic::error(format!(
                    "The script does not define a function named \"{}\".",
                    self.spec.function
                ))
                .at_path(KeyPath::root().key("function")));
            }

            if io.input.is_source() {
                run_source(&self.spec, &mut script, &mut io).await
            } else {
                run_transform(&self.spec, &mut script, &mut io).await
            }
        })
    }
}

/// Loads inline script text or reads a script file through VFS.
async fn load_source(spec: &Checked, io: &NodeIo) -> Result<String, Diagnostic> {
    match &spec.source {
        Source::Inline(s) => Ok(s.clone()),
        Source::File(path) => {
            let place = io.vars.place(path, spec.storage.as_ref())?;
            let mut raw = file_read::open_raw(path, &place, file_read::CHUNK_BYTES).await?;
            let mut buf = Vec::new();
            while let Some(chunk) = raw.next().await? {
                buf.extend_from_slice(&chunk.to_bytes());
            }
            String::from_utf8(buf).map_err(|e| {
                Diagnostic::error(format!("Script file \"{path}\" is not valid UTF-8."))
                    .with_detail(e.to_string())
            })
        }
    }
}

/// Source mode: invokes `function()` once and emits returned objects as a batch.
async fn run_source(
    spec: &Checked,
    script: &mut Script,
    io: &mut NodeIo,
) -> Result<(), Diagnostic> {
    if spec.fields.is_empty() {
        return Err(Diagnostic::error(
            "When running without an input link, declare output columns in \"fields\".",
        )
        .at_path(KeyPath::root().key("fields")));
    }
    let result = script.call(&spec.function, &[]).await?;
    let objects = unpack_objects(result)?;
    if objects.is_empty() {
        return Ok(());
    }
    let batch = build_source_batch(&spec.fields, &objects)?;
    let _ = io.output.send(batch).await;
    Ok(())
}

/// Transform mode: invokes `function(record)` for each incoming row.
async fn run_transform(
    spec: &Checked,
    script: &mut Script,
    io: &mut NodeIo,
) -> Result<(), Diagnostic> {
    while let Some(batch) = io.input.recv().await {
        if batch.num_rows() == 0 {
            continue;
        }
        let mut emitted_rows: Vec<u32> = Vec::with_capacity(batch.num_rows());
        let mut emitted_objs: Vec<Map<String, Value>> = Vec::with_capacity(batch.num_rows());
        let mut rejections: Vec<Rejection> = Vec::new();

        for row in 0..batch.num_rows() {
            let record = row_to_json(&batch, row)?;
            match script.call(&spec.function, &[Value::Object(record)]).await {
                Ok(val) => match unpack_objects(val) {
                    Ok(objs) => {
                        for obj in objs {
                            emitted_rows.push(u32::try_from(row).expect("batch fits u32"));
                            emitted_objs.push(obj);
                        }
                    }
                    Err(d) => rejections.push(Rejection::new(row, "script_error", d.summary)),
                },
                Err(d) => rejections.push(Rejection::new(row, "script_error", d.summary)),
            }
        }

        if !rejections.is_empty() {
            io.output.reject(&batch, &rejections).await?;
        }
        if !emitted_rows.is_empty() {
            let out = build_transform_batch(spec, &batch, &emitted_rows, &emitted_objs)?;
            if !io.output.send(out).await {
                break;
            }
        }
    }
    Ok(())
}

/// Converts a single row of `batch` into a JSON object.
fn row_to_json(batch: &RecordBatch, row: usize) -> Result<Map<String, Value>, Diagnostic> {
    let schema = batch.schema();
    let mut map = Map::with_capacity(batch.num_columns());
    for (i, field) in schema.fields().iter().enumerate() {
        let val = types::json_value(batch.column(i).as_ref(), row)?;
        map.insert(field.name().clone(), val);
    }
    Ok(map)
}

/// Normalizes a script return value into zero, one, or many JSON objects.
fn unpack_objects(val: Value) -> Result<Vec<Map<String, Value>>, Diagnostic> {
    match val {
        Value::Null => Ok(Vec::new()),
        Value::Object(map) => Ok(vec![map]),
        Value::Array(items) => {
            let mut out = Vec::with_capacity(items.len());
            for item in items {
                match item {
                    Value::Object(map) => out.push(map),
                    Value::Null => {}
                    _ => {
                        return Err(Diagnostic::error(
                            "Script array elements must be objects (or null).",
                        ));
                    }
                }
            }
            Ok(out)
        }
        _ => Err(Diagnostic::error(
            "Script function must return an object, an array of objects, or null.",
        )),
    }
}

/// Builds a batch in source mode purely from `fields` and `objects`.
fn build_source_batch(
    fields: &[ScriptField],
    objects: &[Map<String, Value>],
) -> Result<RecordBatch, Diagnostic> {
    let mut arrow_fields = Vec::with_capacity(fields.len());
    let mut cols = Vec::with_capacity(fields.len());
    for f in fields {
        arrow_fields.push(types::field(&f.name, f.value_type, f.scale));
        cols.push(column_from_json(f, objects)?);
    }
    RecordBatch::try_new(Arc::new(Schema::new(arrow_fields)), cols).map_err(arrow_problem)
}

/// Builds a batch in transform mode by merging incoming columns with script `fields`.
fn build_transform_batch(
    spec: &Checked,
    batch: &RecordBatch,
    src_rows: &[u32],
    objects: &[Map<String, Value>],
) -> Result<RecordBatch, Diagnostic> {
    if spec.replace_record {
        return build_source_batch(&spec.fields, objects);
    }

    let idx = UInt32Array::from(src_rows.to_vec());
    let mut arrow_fields: Vec<Field> = Vec::with_capacity(batch.num_columns() + spec.fields.len());
    let mut cols: Vec<ArrayRef> = Vec::with_capacity(batch.num_columns() + spec.fields.len());

    // Keep incoming columns, replacing any column whose name appears in `spec.fields`.
    for (i, f) in batch.schema().fields().iter().enumerate() {
        if let Some(override_spec) = spec.fields.iter().find(|sf| sf.name == *f.name()) {
            arrow_fields.push(types::field(
                &override_spec.name,
                override_spec.value_type,
                override_spec.scale,
            ));
            cols.push(column_from_json(override_spec, objects)?);
        } else {
            arrow_fields.push(f.as_ref().clone());
            let taken = take(batch.column(i).as_ref(), &idx, None).map_err(arrow_problem)?;
            cols.push(taken);
        }
    }

    // Append new fields declared in `spec.fields` that were not in the input schema.
    for sf in &spec.fields {
        if batch.schema().field_with_name(&sf.name).is_err() {
            arrow_fields.push(types::field(&sf.name, sf.value_type, sf.scale));
            cols.push(column_from_json(sf, objects)?);
        }
    }

    let schema = Arc::new(Schema::new_with_metadata(
        arrow_fields,
        batch.schema().metadata().clone(),
    ));
    RecordBatch::try_new(schema, cols).map_err(arrow_problem)
}

/// Extracts and types one column `spec` from `objects`.
fn column_from_json(
    spec: &ScriptField,
    objects: &[Map<String, Value>],
) -> Result<ArrayRef, Diagnostic> {
    match spec.value_type {
        ValueType::String => {
            let vals: Vec<Option<String>> = objects
                .iter()
                .map(|m| match m.get(&spec.name) {
                    None | Some(Value::Null) => None,
                    Some(Value::String(s)) => Some(s.clone()),
                    Some(other) => Some(other.to_string()),
                })
                .collect();
            Ok(Arc::new(StringArray::from(vals)))
        }
        ValueType::Json => {
            let vals: Vec<Option<String>> = objects
                .iter()
                .map(|m| match m.get(&spec.name) {
                    None | Some(Value::Null) => None,
                    Some(other) => Some(other.to_string()),
                })
                .collect();
            Ok(Arc::new(StringArray::from(vals)))
        }
        ValueType::Integer => {
            let mut vals = Vec::with_capacity(objects.len());
            for m in objects {
                let v = match m.get(&spec.name) {
                    None | Some(Value::Null) => None,
                    Some(Value::Number(n)) => n.as_i64().or_else(|| n.as_f64().map(|f| f as i64)),
                    Some(Value::String(s)) => s.trim().parse::<i64>().ok(),
                    Some(Value::Bool(b)) => Some(i64::from(*b)),
                    _ => None,
                };
                vals.push(v);
            }
            Ok(Arc::new(Int64Array::from(vals)))
        }
        ValueType::Number => {
            let mut vals = Vec::with_capacity(objects.len());
            for m in objects {
                let v = match m.get(&spec.name) {
                    None | Some(Value::Null) => None,
                    Some(Value::Number(n)) => n.as_f64(),
                    Some(Value::String(s)) => s.trim().parse::<f64>().ok(),
                    Some(Value::Bool(b)) => Some(if *b { 1.0 } else { 0.0 }),
                    _ => None,
                };
                vals.push(v);
            }
            Ok(Arc::new(Float64Array::from(vals)))
        }
        ValueType::Boolean => {
            let vals: Vec<Option<bool>> = objects
                .iter()
                .map(|m| match m.get(&spec.name) {
                    None | Some(Value::Null) => None,
                    Some(Value::Bool(b)) => Some(*b),
                    Some(Value::Number(n)) => n.as_i64().map(|i| i != 0),
                    Some(Value::String(s)) => match s.trim().to_ascii_lowercase().as_str() {
                        "true" | "1" | "yes" => Some(true),
                        "false" | "0" | "no" => Some(false),
                        _ => None,
                    },
                    _ => None,
                })
                .collect();
            Ok(Arc::new(BooleanArray::from(vals)))
        }
        ValueType::Date | ValueType::Timestamp | ValueType::BigNumber | ValueType::Binary => {
            let raw: Vec<Option<String>> = objects
                .iter()
                .map(|m| match m.get(&spec.name) {
                    None | Some(Value::Null) => None,
                    Some(Value::String(s)) => Some(s.clone()),
                    Some(other) => Some(other.to_string()),
                })
                .collect();
            let arr: ArrayRef = Arc::new(StringArray::from(raw));
            let conv = Converter::new(
                &DataType::Utf8,
                spec.value_type,
                spec.scale,
                &Format::default(),
            )?;
            let (out, _) = conv.convert_lenient(&arr)?;
            Ok(out)
        }
    }
}
