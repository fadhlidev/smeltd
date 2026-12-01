//! `detect_empty_stream`: sends one record of nulls when its input ends
//! without any record, and nothing otherwise.
//!
//! ```yaml
//! - id: nothing_found
//!   type: detect_empty_stream
//!   fields:              # optional: fields of the null record
//!     - { name: customer, type: string }
//!     - { name: total, type: number }
//! ```
//!
//! Handy to still run the nodes after it (write a "no data" line, set a
//! flag) when a query found nothing. Without `fields`, the null record
//! takes the fields of the input when an empty batch told them, else it
//! has no fields at all.

use std::collections::HashSet;
use std::sync::Arc;

use arrow_array::{RecordBatch, RecordBatchOptions, new_null_array};
use arrow_schema::{Field, Schema, SchemaRef};
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath, ValueType};

use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};
use crate::types;

/// Node type marker.
pub struct DetectEmptyStream;

/// Config of [`DetectEmptyStream`].
#[derive(Debug, Default, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct DetectEmptyStreamConfig {
    /// Fields of the null record, in order. Leave out to take the fields
    /// of the input.
    #[serde(default)]
    pub fields: Vec<NullField>,
}

/// One field of the null record.
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct NullField {
    /// Field name.
    pub name: String,
    /// Field type.
    #[serde(rename = "type", default = "string_type")]
    pub ty: ValueType,
}

/// Default field type.
fn string_type() -> ValueType {
    ValueType::String
}

impl NodeSpec for DetectEmptyStream {
    const TYPE: &'static str = "detect_empty_stream";
    const CATEGORY: Category = Category::Flow;
    const ICON: &'static str = "circle-dashed";
    type Config = DetectEmptyStreamConfig;
    const DESCRIPTION: &'static str = "Sends one record of nulls when its input ends without any record, and nothing otherwise. The record has the listed `fields`, else the fields of the input.";
    const EXAMPLE: &'static str = r#"- id: nothing_found
  type: detect_empty_stream
  fields:            # optional: fields of the null record
    - { name: customer, type: string }
"#;
    // Copies would each see a share: an idle copy would report "empty".
    const SINGLE_COPY: bool = true;

    /// Checks the listed field names: none blank, none twice.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        let mut seen = HashSet::new();
        let mut fields = Vec::with_capacity(config.fields.len());
        for (i, f) in config.fields.iter().enumerate() {
            let at = KeyPath::root().key("fields").index(i).key("name");
            if f.name.trim().is_empty() {
                return Err(Diagnostic::error("Every field needs a name.").at_path(at));
            }
            if !seen.insert(f.name.as_str()) {
                return Err(Diagnostic::error(format!(
                    "The field \"{}\" is listed twice.",
                    f.name
                ))
                .at_path(at));
            }
            fields.push(types::field(&f.name, f.ty, None));
        }
        let listed = (!fields.is_empty()).then(|| Arc::new(Schema::new(fields)));
        Ok(Box::new(Detector { listed }))
    }
}

/// Runnable [`DetectEmptyStream`].
struct Detector {
    /// Fields of the null record from the config, if listed.
    listed: Option<SchemaRef>,
}

impl Node for Detector {
    /// Reads the whole input; when no record came, sends the null record.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let mut any = false;
            let mut told: Option<SchemaRef> = None;
            while let Some(b) = io.input.recv().await {
                any |= b.num_rows() > 0;
                told.get_or_insert_with(|| b.schema());
            }
            if any {
                return Ok(());
            }
            let schema = self
                .listed
                .or(told)
                .unwrap_or_else(|| Arc::new(Schema::empty()));
            io.output.send(null_record(&schema)?).await;
            Ok(())
        })
    }
}

/// One record with a null in every field of `schema`. Fields become
/// nullable, since the input may have declared some as never null.
///
/// # Errors
/// Arrow refusing the columns (a bug).
fn null_record(schema: &Schema) -> Result<RecordBatch, Diagnostic> {
    let fields: Vec<Field> = schema
        .fields()
        .iter()
        .map(|f| f.as_ref().clone().with_nullable(true))
        .collect();
    let columns = fields
        .iter()
        .map(|f| new_null_array(f.data_type(), 1))
        .collect();
    let schema = Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()));
    let options = RecordBatchOptions::new().with_row_count(Some(1));
    RecordBatch::try_new_with_options(schema, columns, &options).map_err(|e| {
        Diagnostic::error("The null record could not be built.").with_detail(e.to_string())
    })
}

#[cfg(test)]
mod tests {
    use arrow_array::{Array, ArrayRef, Int64Array};
    use arrow_schema::DataType;
    use serde_json::json;

    use super::*;
    use crate::nodes::testing::config;
    use crate::pipeline::run_detached;

    /// `n` records with `id` from `first`; `id` declared never null.
    fn ids(first: i64, n: i64) -> RecordBatch {
        let c: ArrayRef = Arc::new(Int64Array::from_iter_values(first..first + n));
        let schema = Schema::new(vec![Field::new("id", DataType::Int64, false)]);
        RecordBatch::try_new(Arc::new(schema), vec![c]).expect("batch")
    }

    /// Builds the node from `v`.
    fn node(v: serde_json::Value) -> Box<dyn Node> {
        DetectEmptyStream::build(config(v)).expect("build")
    }

    /// Runs `n` on `input` and returns what it sent.
    async fn out(n: Box<dyn Node>, input: Vec<RecordBatch>) -> Vec<RecordBatch> {
        run_detached(n, Some(input), &[])
            .await
            .expect("run")
            .batches
    }

    /// Any record in, nothing out, wherever the record sits.
    #[tokio::test]
    async fn records_mean_silence() {
        let input = vec![ids(0, 0), ids(0, 2), ids(2, 0)];
        assert!(out(node(json!({})), input).await.is_empty());
        let listed = json!({ "fields": [{ "name": "a" }] });
        assert!(out(node(listed), vec![ids(0, 1)]).await.is_empty());
    }

    /// Listed fields win over the input's, with their types, all null.
    #[tokio::test]
    async fn listed_fields() {
        let cfg = json!({ "fields": [
            { "name": "a" }, { "name": "n", "type": "integer" }, { "name": "j", "type": "json" }
        ] });
        let got = out(node(cfg), vec![ids(0, 0)]).await;
        assert_eq!(got.len(), 1);
        let b = &got[0];
        assert_eq!(b.num_rows(), 1);
        let names: Vec<_> = b
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect();
        assert_eq!(names, ["a", "n", "j"]);
        assert_eq!(b.column(0).data_type(), &DataType::Utf8);
        assert_eq!(b.column(1).data_type(), &DataType::Int64);
        assert_eq!(
            types::value_type(b.schema().field(2)),
            Some(ValueType::Json)
        );
        assert!(b.columns().iter().all(|c| c.null_count() == 1));
    }

    /// Without listed fields, an empty batch tells the fields; never-null
    /// fields turn nullable to hold the null.
    #[tokio::test]
    async fn input_fields() {
        let got = out(node(json!({})), vec![ids(0, 0), ids(0, 0)]).await;
        assert_eq!(got.len(), 1);
        let b = &got[0];
        assert_eq!((b.num_rows(), b.num_columns()), (1, 1));
        assert!(b.schema().field(0).is_nullable());
        assert_eq!(b.column(0).null_count(), 1);
    }

    /// No batch at all: one record with no fields.
    #[tokio::test]
    async fn no_fields() {
        let got = out(node(json!({})), Vec::new()).await;
        assert_eq!(got.len(), 1);
        assert_eq!((got[0].num_rows(), got[0].num_columns()), (1, 0));
    }

    /// Config: blank and repeated names, unknown keys and types.
    #[test]
    fn config_checks() {
        let c: DetectEmptyStreamConfig = config(json!({}));
        assert!(c.fields.is_empty());
        let blank = DetectEmptyStream::build(config(json!({ "fields": [{ "name": "" }] })));
        let blank = blank.err().expect("refused");
        assert_eq!(blank.summary, "Every field needs a name.");
        assert_eq!(
            blank.location.path.map(|p| p.to_string()).as_deref(),
            Some("fields[0].name")
        );
        let twice = json!({ "fields": [{ "name": "a" }, { "name": "a", "type": "integer" }] });
        let twice = DetectEmptyStream::build(config(twice))
            .err()
            .expect("refused");
        assert_eq!(twice.summary, "The field \"a\" is listed twice.");
        assert!(serde_json::from_value::<DetectEmptyStreamConfig>(json!({ "x": 1 })).is_err());
        let bad_type = json!({ "fields": [{ "name": "a", "type": "nope" }] });
        assert!(serde_json::from_value::<DetectEmptyStreamConfig>(bad_type).is_err());
    }

    /// The null record keeps the schema metadata.
    #[test]
    fn keeps_metadata() {
        let meta = std::collections::HashMap::from([("k".to_owned(), "v".to_owned())]);
        let schema = Schema::new_with_metadata(vec![Field::new("a", DataType::Utf8, false)], meta);
        let b = null_record(&schema).expect("record");
        assert_eq!(
            b.schema().metadata().get("k").map(String::as_str),
            Some("v")
        );
    }
}
