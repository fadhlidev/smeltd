//! `generate_records`: emits `limit` records, each with the same field values.
//! Handy for tests, demos and as a trigger for a single run of downstream nodes.

use std::sync::Arc;

use arrow_array::{
    ArrayRef, BooleanArray, Float64Array, Int64Array, RecordBatch, RecordBatchOptions, StringArray,
};
use arrow_schema::{DataType, Field, Schema};
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath, ValueType};

use crate::pipeline::{BATCH_ROWS, Node, NodeFuture, NodeIo};
use crate::registry::NodeSpec;
use crate::types::{self, BadValueOr, Converter, Format};

/// Node type marker.
pub struct GenerateRecords;

/// Config of [`GenerateRecords`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct GenerateRecordsConfig {
    /// How many records to emit.
    pub limit: u64,
    /// Fields of every record. Leave empty for records without fields.
    #[serde(default)]
    pub fields: Vec<FieldValue>,
}

/// One generated field.
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct FieldValue {
    /// Field name.
    pub name: String,
    /// Field type.
    #[serde(rename = "type", default = "string_type")]
    pub ty: ValueType,
    /// Value in every record. Leave out for null.
    #[serde(default)]
    pub value: serde_json::Value,
    /// How a text `value` is read, e.g. `mask: "%d/%m/%Y"` for dates.
    #[serde(default)]
    pub format: Format,
}

/// Default field type.
fn string_type() -> ValueType {
    ValueType::String
}

impl NodeSpec for GenerateRecords {
    const TYPE: &'static str = "generate_records";
    type Config = GenerateRecordsConfig;

    /// Builds one full batch up front; running only hands out cheap clones of it.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        let rows = usize::try_from(config.limit)
            .unwrap_or(usize::MAX)
            .min(BATCH_ROWS);
        let mut fields = Vec::with_capacity(config.fields.len());
        let mut columns = Vec::with_capacity(config.fields.len());
        for (i, f) in config.fields.iter().enumerate() {
            let at = KeyPath::root().key("fields").index(i);
            let (data_type, column) = column(f, rows).map_err(|d| d.under(&at))?;
            let field = types::field(&f.name, f.ty, None);
            fields
                .push(Field::new(&f.name, data_type, true).with_metadata(field.metadata().clone()));
            columns.push(column);
        }
        let options = RecordBatchOptions::new().with_row_count(Some(rows));
        let batch =
            RecordBatch::try_new_with_options(Arc::new(Schema::new(fields)), columns, &options)
                .map_err(|e| {
                    Diagnostic::error("These fields can't be combined into records.")
                        .with_detail(e.to_string())
                        .at_path(KeyPath::root().key("fields"))
                })?;
        Ok(Box::new(Generator {
            batch,
            limit: config.limit,
        }))
    }
}

/// `rows` copies of the field's value as an Arrow column, or why that's impossible.
fn column(f: &FieldValue, rows: usize) -> Result<(DataType, ArrayRef), Diagnostic> {
    use serde_json::Value as J;
    let at = || KeyPath::root().key("value");
    let mismatch = |want: &str| {
        Diagnostic::error(format!(
            "The value of \"{}\" must be {want}, but it is {}.",
            f.name,
            describe(&f.value)
        ))
        .with_detail(format!(
            "field `{}`: expected {:?}, got {}",
            f.name, f.ty, f.value
        ))
        .at_path(at())
    };
    let column: ArrayRef = match (f.ty, &f.value) {
        (ValueType::String, J::Null) => Arc::new(StringArray::new_null(rows)),
        (ValueType::String, J::String(s)) => Arc::new(StringArray::new_repeated(s, rows)),
        (ValueType::String, J::Number(_) | J::Bool(_)) => {
            Arc::new(StringArray::new_repeated(f.value.to_string(), rows))
        }
        (ValueType::String, _) => return Err(mismatch("text")),
        (ValueType::Integer, J::Null) => Arc::new(Int64Array::new_null(rows)),
        (ValueType::Integer, J::Number(n)) => {
            let n = n.as_i64().ok_or_else(|| mismatch("a whole number"))?;
            Arc::new(Int64Array::from_value(n, rows))
        }
        (ValueType::Integer, _) => return Err(mismatch("a whole number")),
        (ValueType::Number, J::Null) => Arc::new(Float64Array::new_null(rows)),
        (ValueType::Number, J::Number(n)) => {
            let n = n.as_f64().ok_or_else(|| mismatch("a number"))?;
            Arc::new(Float64Array::from_value(n, rows))
        }
        (ValueType::Number, _) => return Err(mismatch("a number")),
        (ValueType::Boolean, J::Null) => Arc::new(BooleanArray::new_null(rows)),
        (ValueType::Boolean, J::Bool(b)) => Arc::new(BooleanArray::from(vec![*b; rows])),
        (ValueType::Boolean, _) => return Err(mismatch("true or false")),
        (other, J::Null) => arrow_array::new_null_array(&types::data_type(other, None), rows),
        (other, value) => {
            // Everything else is written as text (JSON as its own text) and
            // converted, so masks and parsing match every other node.
            let text = match value {
                J::String(s) => s.clone(),
                v if other == ValueType::Json || matches!(v, J::Number(_)) => v.to_string(),
                _ => return Err(mismatch(types::describe(other))),
            };
            let source: ArrayRef = Arc::new(StringArray::new_repeated(&text, rows));
            let converter = Converter::new(&DataType::Utf8, other, None, &f.format)?;
            match converter.convert(&source) {
                Ok(column) => column,
                Err(BadValueOr::Bad(bad)) => {
                    return Err(bad
                        .to_diagnostic(f.format.mask.as_deref())
                        .with_detail(format!("field `{}`", f.name))
                        .at_path(at()));
                }
                Err(BadValueOr::Other(d)) => return Err(d),
            }
        }
    };
    Ok((column.data_type().clone(), column))
}

/// Plain-words description of a JSON value, for messages.
fn describe(v: &serde_json::Value) -> String {
    use serde_json::Value as J;
    match v {
        J::Null => "empty".into(),
        J::Bool(b) => format!("{b}"),
        J::Number(n) => format!("the number {n}"),
        J::String(s) => format!("the text \"{s}\""),
        J::Array(_) => "a list".into(),
        J::Object(_) => "a mapping".into(),
    }
}

/// Runnable [`GenerateRecords`].
struct Generator {
    /// A full batch (`min(limit, BATCH_ROWS)` rows) of the generated records.
    batch: RecordBatch,
    /// Records left to emit in total.
    limit: u64,
}

impl Node for Generator {
    /// Sends full batches, then the remainder as a zero-copy slice.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let full = self.batch.num_rows() as u64;
            let mut left = self.limit;
            while left > 0 {
                let batch = if left >= full {
                    self.batch.clone()
                } else {
                    // `left < full <= BATCH_ROWS`, so it fits in usize.
                    self.batch.slice(0, usize::try_from(left).unwrap_or(0))
                };
                left -= batch.num_rows() as u64;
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
    use serde_json::json;

    use super::*;
    use crate::nodes::testing::{collect, config};

    /// Builds the node from a JSON config.
    fn build(v: serde_json::Value) -> Result<Box<dyn Node>, Diagnostic> {
        GenerateRecords::build(config(v))
    }

    /// Emits exactly `limit` records, split into batches of at most BATCH_ROWS.
    #[tokio::test]
    async fn emits_limit_records() {
        let limit = BATCH_ROWS * 2 + 5;
        let node = build(json!({
            "limit": limit,
            "fields": [
                { "name": "s", "value": "hi" },
                { "name": "i", "type": "integer", "value": 7 },
                { "name": "n", "type": "number", "value": 1.5 },
                { "name": "b", "type": "boolean", "value": true },
                { "name": "z", "type": "integer" }
            ]
        }))
        .expect("build");
        let batches = collect(node, Vec::new()).await.expect("run");
        let rows: Vec<usize> = batches.iter().map(RecordBatch::num_rows).collect();
        assert_eq!(rows, [BATCH_ROWS, BATCH_ROWS, 5]);
        let b = &batches[2];
        let names: Vec<&str> = b
            .schema_ref()
            .fields()
            .iter()
            .map(|f| f.name().as_str())
            .collect();
        assert_eq!(names, ["s", "i", "n", "b", "z"]);
        assert_eq!(b.column(1).data_type(), &DataType::Int64);
        assert_eq!(b.column(4).null_count(), 5);
    }

    /// Records without fields still count, and a zero limit emits nothing.
    #[tokio::test]
    async fn handles_empty_records_and_zero_limit() {
        let batches = collect(build(json!({ "limit": 3 })).expect("build"), Vec::new())
            .await
            .expect("run");
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 3);
        let none = collect(build(json!({ "limit": 0 })).expect("build"), Vec::new())
            .await
            .expect("run");
        assert!(none.is_empty());
    }

    /// Numbers and booleans in a string field become their text.
    #[tokio::test]
    async fn stringifies_scalars() {
        let node = build(json!({ "limit": 1, "fields": [{ "name": "s", "value": 12 }] }));
        let batches = collect(node.expect("build"), Vec::new())
            .await
            .expect("run");
        let s = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("utf8");
        assert_eq!(s.value(0), "12");
    }

    /// A value that doesn't fit its type is reported at the value, in plain words.
    #[test]
    fn rejects_mismatched_values() {
        let err = |v| build(v).err().expect("fails");
        let d = err(
            json!({ "limit": 1, "fields": [{ "name": "a" }, { "name": "n", "type": "integer", "value": "x" }] }),
        );
        assert_eq!(
            d.summary,
            "The value of \"n\" must be a whole number, but it is the text \"x\"."
        );
        assert_eq!(
            d.location.path.map(|p| p.to_string()).as_deref(),
            Some("fields[1].value")
        );
        for (ty, value) in [
            ("integer", json!(1.5)),
            ("number", json!(true)),
            ("boolean", json!(1)),
            ("string", json!([1])),
            ("string", json!({})),
        ] {
            let d =
                err(json!({ "limit": 1, "fields": [{ "name": "f", "type": ty, "value": value }] }));
            assert!(d.summary.starts_with("The value of \"f\" must be"), "{d:?}");
        }
        let d = err(json!({ "limit": 1, "fields": [
            { "name": "d", "type": "date", "value": "15-11-2026", "format": { "mask": "%d/%m/%Y" } }
        ] }));
        assert_eq!(
            d.summary,
            "\"15-11-2026\" is not a date in the format %d/%m/%Y."
        );
        assert_eq!(
            d.location.path.map(|p| p.to_string()).as_deref(),
            Some("fields[0].value")
        );
        let d = err(json!({ "limit": 1, "fields": [
            { "name": "d", "type": "date", "value": "x", "format": { "mask": "%Q" } }
        ] }));
        assert_eq!(
            d.location.path.map(|p| p.to_string()).as_deref(),
            Some("fields[0].format.mask")
        );
    }

    /// Dates, timestamps, exact numbers, JSON and bytes are read from text.
    #[tokio::test]
    async fn generates_every_type() {
        let node = build(json!({
            "limit": 2,
            "fields": [
                { "name": "d", "type": "date", "value": "15/11/2026", "format": { "mask": "%d/%m/%Y" } },
                { "name": "t", "type": "timestamp", "value": "2026-11-15T10:00:00+07:00" },
                { "name": "m", "type": "big_number", "value": "12.5" },
                { "name": "j", "type": "json", "value": { "a": [1, 2] } },
                { "name": "b", "type": "binary", "value": "hi" },
                { "name": "n", "type": "date" }
            ]
        }))
        .expect("build");
        let batches = collect(node, Vec::new()).await.expect("run");
        let b = &batches[0];
        let text = |i: usize| {
            arrow_cast::display::ArrayFormatter::try_new(
                b.column(i).as_ref(),
                &arrow_cast::display::FormatOptions::default(),
            )
            .expect("formatter")
            .value(1)
            .to_string()
        };
        assert_eq!(text(0), "2026-11-15");
        assert_eq!(text(1), "2026-11-15T03:00:00Z");
        assert_eq!(text(2), "12.5000000000");
        assert_eq!(text(3), r#"{"a":[1,2]}"#);
        assert_eq!(text(4), "6869");
        assert_eq!(b.column(5).null_count(), 2);
        let schema = b.schema();
        assert_eq!(
            crate::types::value_type(schema.field(3)),
            Some(ValueType::Json)
        );
    }

    /// Stops early once nobody downstream listens.
    #[tokio::test]
    async fn stops_when_downstream_is_gone() {
        let node = build(json!({ "limit": u64::MAX })).expect("build");
        let (io, rx) = crate::nodes::testing::io(None);
        drop(rx);
        node.run(io).await.expect("run");
    }
}
