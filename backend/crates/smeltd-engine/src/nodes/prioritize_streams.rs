//! `prioritize_streams`: drains multiple incoming streams strictly in the
//! configured node-id order so higher-priority streams finish before lower-
//! priority streams are emitted.
//!
//! ```yaml
//! - id: merge_prio
//!   type: prioritize_streams
//!   order: [high_prio, low_prio]
//! ```

use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};

/// Node type marker.
pub struct PrioritizeStreams;

/// Config of [`PrioritizeStreams`].
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct PrioritizeStreamsConfig {
    /// Upstream node IDs in priority order (drained sequentially from first to last).
    pub order: Vec<String>,
}

impl NodeSpec for PrioritizeStreams {
    const TYPE: &'static str = "prioritize_streams";
    const CATEGORY: Category = Category::Flow;
    const ICON: &'static str = "list-start";
    const SEPARATE_INPUTS: bool = true;
    type Config = PrioritizeStreamsConfig;
    const DESCRIPTION: &'static str = "Reads multiple incoming streams in strict priority order, draining each upstream node completely before advancing to the next.";
    const EXAMPLE: &'static str = r#"- id: merge_prio
  type: prioritize_streams
  order: [high_prio, low_prio]
"#;

    /// Validates non-empty `order`.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        if config.order.is_empty() {
            return Err(
                Diagnostic::error("`order` must list at least one upstream node id.")
                    .at_path(KeyPath::root().key("order")),
            );
        }
        Ok(Box::new(Runner { config }))
    }
}

/// Runnable `prioritize_streams` node.
struct Runner {
    /// Validated config.
    config: PrioritizeStreamsConfig,
}

impl Node for Runner {
    /// Drains each named incoming stream in `order`, followed by any unlisted streams.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let mut streams = io.streams;
            for name in &self.config.order {
                if let Some(pos) = streams.iter().position(|(lbl, _)| lbl.as_ref() == name) {
                    let (_, mut input) = streams.remove(pos);
                    while let Some(batch) = input.recv().await {
                        if io.env.cancel.is_cancelled() || !io.output.send(batch).await {
                            return Ok(());
                        }
                    }
                }
            }
            // Drain any remaining connected streams not explicitly listed.
            for (_, mut input) in streams {
                while let Some(batch) = input.recv().await {
                    if io.env.cancel.is_cancelled() || !io.output.send(batch).await {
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
    use smeltd_spec::Movement;

    use super::*;
    use crate::nodes::testing::config;
    use crate::pipeline::{InfoInputs, Input, NodeIo, Output, Stats};

    #[tokio::test]
    async fn emits_streams_in_configured_priority_order() {
        let stats = Arc::new(Stats::default());
        let (tx1, rx1) = async_channel::bounded(4);
        let (tx2, rx2) = async_channel::bounded(4);
        let (otx, orx) = async_channel::bounded(4);

        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
        let b_low = RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(vec![1]))])
            .expect("b1");
        let b_high =
            RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![99]))]).expect("b2");
        tx1.try_send(b_low).expect("send 1");
        drop(tx1);
        tx2.try_send(b_high).expect("send 2");
        drop(tx2);

        let mut output = Output::new(Movement::Copy, stats.clone());
        output.connect(None, otx);
        let io = NodeIo {
            step: "prio".into(),
            input: Input::new(None, stats.clone()),
            streams: vec![
                ("low".into(), Input::new(Some(rx1), stats.clone())),
                ("high".into(), Input::new(Some(rx2), stats.clone())),
            ],
            info: InfoInputs::new(Vec::new(), stats),
            output,
            result: Arc::default(),
            vars: Arc::default(),
            env: Arc::default(),
        };

        let cfg: PrioritizeStreamsConfig = config(json!({ "order": ["high", "low"] }));
        PrioritizeStreams::build(cfg)
            .expect("build")
            .run(io)
            .await
            .expect("run");

        let first = orx.try_recv().expect("first");
        let second = orx.try_recv().expect("second");
        assert_eq!(
            first
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("i64")
                .value(0),
            99
        );
        assert_eq!(
            second
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("i64")
                .value(0),
            1
        );
    }
}
