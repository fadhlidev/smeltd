//! `get_records_from_stream`: reads records passed from a previous workflow
//! task or parent stream (`io.result`) and emits them downstream, optionally
//! selecting a subset of fields.

use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::Schema;
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::Diagnostic;

use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};

/// Node type marker for `get_records_from_stream`.
pub struct GetRecordsFromStream;

/// Config of [`GetRecordsFromStream`].
#[derive(Debug, Default, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct GetRecordsFromStreamConfig {
    /// Optional list of field names to project from incoming result batches.
    #[serde(default)]
    pub fields: Vec<String>,
}

impl NodeSpec for GetRecordsFromStream {
    const TYPE: &'static str = "get_records_from_stream";
    const CATEGORY: Category = Category::Input;
    const ICON: &'static str = "radio";
    type Config = GetRecordsFromStreamConfig;
    const DESCRIPTION: &'static str = "Reads records carried in from a previous stream or workflow task result and emits them into the pipeline.";
    const EXAMPLE: &'static str = r#"- id: stream_in
  type: get_records_from_stream
  fields: [id, payload]
"#;

    /// Builds the stream record reader.
    fn build(c: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        Ok(Box::new(StreamReader(c)))
    }
}

/// Runnable form of [`GetRecordsFromStream`].
struct StreamReader(GetRecordsFromStreamConfig);

/// Projects `batch` to only `fields` if non-empty.
fn project_batch(batch: RecordBatch, fields: &[String]) -> Result<RecordBatch, Diagnostic> {
    if fields.is_empty() {
        return Ok(batch);
    }
    let schema = batch.schema();
    let mut out_fields = Vec::with_capacity(fields.len());
    let mut out_cols = Vec::with_capacity(fields.len());
    for name in fields {
        let idx = schema
            .index_of(name)
            .map_err(|_| Diagnostic::error(format!("Stream field `{name}` not found.")))?;
        out_fields.push(schema.field(idx).clone());
        out_cols.push(batch.column(idx).clone());
    }
    RecordBatch::try_new(Arc::new(Schema::new(out_fields)), out_cols)
        .map_err(|e| Diagnostic::error(format!("get_records_from_stream projection failed: {e}")))
}

impl Node for StreamReader {
    /// Emits all batches from `io.result.records()` (and forwards `io.input` if wired).
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let fields = self.0.fields;
            for batch in io.result.previous_records() {
                if io.env.cancel.is_cancelled() {
                    return Ok(());
                }
                let projected = project_batch(batch.clone(), &fields)?;
                if !io.output.send(projected).await {
                    return Ok(());
                }
            }
            while let Some(batch) = io.input.recv().await {
                if io.env.cancel.is_cancelled() {
                    return Ok(());
                }
                let projected = project_batch(batch, &fields)?;
                if !io.output.send(projected).await {
                    return Ok(());
                }
            }
            Ok(())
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

    #[tokio::test]
    async fn projects_stream_fields() {
        let id: ArrayRef = Arc::new(Int64Array::from(vec![1, 2]));
        let name: ArrayRef = Arc::new(StringArray::from(vec!["a", "b"]));
        let batch = RecordBatch::try_from_iter([("id", id), ("name", name)]).expect("batch");

        let node =
            GetRecordsFromStream::build(config(json!({ "fields": ["name"] }))).expect("build");
        let out = collect(node, vec![batch]).await.expect("run");
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].num_columns(), 1);
        assert_eq!(out[0].schema().field(0).name(), "name");
    }
}
