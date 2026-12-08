//! `output_steps_metrics`: emits execution metrics (step name, records read,
//! records written, batches, elapsed milliseconds) for observed pipeline streams.

use std::sync::Arc;
use std::time::Instant;

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::Diagnostic;

use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};

/// Node type marker for `output_steps_metrics`.
pub struct OutputStepsMetrics;

/// Config of [`OutputStepsMetrics`].
#[derive(Debug, Default, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct OutputStepsMetricsConfig {
    /// Optional list of step names to label in the emitted metrics report.
    #[serde(default)]
    pub step_names: Vec<String>,
}

impl NodeSpec for OutputStepsMetrics {
    const TYPE: &'static str = "output_steps_metrics";
    const CATEGORY: Category = Category::Statistics;
    const ICON: &'static str = "bar-chart-3";
    type Config = OutputStepsMetricsConfig;
    const DESCRIPTION: &'static str = "Collects and emits step execution metrics (step name, records read, batches, elapsed duration) as records.";
    const EXAMPLE: &'static str = r#"- id: step_metrics
  type: output_steps_metrics
  step_names: [read_csv, transform]
"#;

    /// Builds the step metrics collector node.
    fn build(c: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        Ok(Box::new(MetricsRunner(c)))
    }
}

/// Runnable form of [`OutputStepsMetrics`].
struct MetricsRunner(OutputStepsMetricsConfig);

impl Node for MetricsRunner {
    /// Drains any incoming batches, measures throughput, and emits one metrics row per step.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let started = Instant::now();
            let mut records_read: i64 = 0;
            let mut batches: i64 = 0;
            while let Some(batch) = io.input.recv().await {
                if io.env.cancel.is_cancelled() {
                    return Ok(());
                }
                records_read += batch.num_rows() as i64;
                batches += 1;
            }
            let duration_ms = started.elapsed().as_millis() as i64;

            let labels: Vec<String> = if self.0.step_names.is_empty() {
                vec![io.step.to_string()]
            } else {
                self.0.step_names
            };
            let n = labels.len();
            let schema = Arc::new(Schema::new(vec![
                Field::new("step_name", DataType::Utf8, false),
                Field::new("records_read", DataType::Int64, false),
                Field::new("batches", DataType::Int64, false),
                Field::new("duration_ms", DataType::Int64, false),
            ]));
            let arrays: Vec<ArrayRef> = vec![
                Arc::new(StringArray::from(labels)),
                Arc::new(Int64Array::from(vec![records_read; n])),
                Arc::new(Int64Array::from(vec![batches; n])),
                Arc::new(Int64Array::from(vec![duration_ms; n])),
            ];
            let out = RecordBatch::try_new(schema, arrays)
                .map_err(|e| Diagnostic::error(format!("output_steps_metrics batch error: {e}")))?;
            let _ = io.output.send(out).await;
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{ArrayRef, Int64Array, RecordBatch};
    use serde_json::json;

    use super::*;
    use crate::nodes::testing::{collect, config};

    #[tokio::test]
    async fn emits_metrics_summary_rows() {
        let col: ArrayRef = Arc::new(Int64Array::from(vec![10, 20, 30]));
        let batch = RecordBatch::try_from_iter([("v", col)]).expect("batch");

        let node = OutputStepsMetrics::build(config(json!({
            "step_names": ["extract", "load"]
        })))
        .expect("build");

        let out = collect(node, vec![batch]).await.expect("run");
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].num_rows(), 2);
        let read = out[0]
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("i64");
        assert_eq!(read.value(0), 3);
    }
}
