//! `delay_record`: throttles a stream by sleeping for a configured duration
//! per record while remaining immediately responsive to cancellation.
//!
//! ```yaml
//! - id: throttle
//!   type: delay_record
//!   timeout: 50
//!   unit: milliseconds
//! ```

use std::time::Duration;

use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::Diagnostic;

use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};

/// Node type marker.
pub struct DelayRecord;

/// Time unit for [`DelayRecordConfig::timeout`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum DelayUnit {
    /// Milliseconds.
    #[default]
    Milliseconds,
    /// Seconds.
    Seconds,
    /// Minutes.
    Minutes,
}

/// Config of [`DelayRecord`].
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct DelayRecordConfig {
    /// Duration to pause for each incoming record.
    pub timeout: u64,
    /// Unit for `timeout` (default `milliseconds`).
    #[serde(default)]
    pub unit: DelayUnit,
}

impl NodeSpec for DelayRecord {
    const TYPE: &'static str = "delay_record";
    const CATEGORY: Category = Category::Utility;
    const ICON: &'static str = "timer";
    type Config = DelayRecordConfig;
    const DESCRIPTION: &'static str = "Delays each incoming record by a configured duration (milliseconds, seconds, or minutes) for rate-limiting.";
    const EXAMPLE: &'static str = r#"- id: throttle
  type: delay_record
  timeout: 50
  unit: milliseconds
"#;

    /// Builds the delay node.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        let per_row = match config.unit {
            DelayUnit::Milliseconds => Duration::from_millis(config.timeout),
            DelayUnit::Seconds => Duration::from_secs(config.timeout),
            DelayUnit::Minutes => Duration::from_secs(config.timeout.saturating_mul(60)),
        };
        Ok(Box::new(Runner { per_row }))
    }
}

/// Runnable `delay_record` node.
struct Runner {
    /// Sleep duration per row.
    per_row: Duration,
}

impl Node for Runner {
    /// Emits each row (sliced individually when delay > 0) after waiting `per_row`.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            while let Some(batch) = io.input.recv().await {
                if self.per_row.is_zero() {
                    if !io.output.send(batch).await {
                        break;
                    }
                    continue;
                }
                for row in 0..batch.num_rows() {
                    tokio::select! {
                        () = io.env.cancel.cancelled() => return Ok(()),
                        () = tokio::time::sleep(self.per_row) => {}
                    }
                    let single = batch.slice(row, 1);
                    if !io.output.send(single).await {
                        return Ok(());
                    }
                }
            }
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{Int64Array, RecordBatch};
    use arrow_schema::{DataType, Field, Schema};
    use serde_json::json;

    use super::*;
    use crate::nodes::testing::{collect, config};

    #[tokio::test]
    async fn delays_and_forwards_each_record() {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![1, 2]))])
            .expect("batch");

        let cfg: DelayRecordConfig = config(json!({ "timeout": 1, "unit": "milliseconds" }));
        let out = collect(DelayRecord::build(cfg).expect("build"), vec![batch])
            .await
            .expect("run");
        let total_rows: usize = out.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(total_rows, 2);
    }
}
