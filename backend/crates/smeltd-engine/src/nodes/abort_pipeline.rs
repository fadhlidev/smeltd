//! `abort_pipeline`: fails the run once more than `threshold` records reach
//! it. Put it behind a check (a filter port, an error link) to stop a run
//! that saw data it must not go on with. Records up to the threshold pass on.

use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::Diagnostic;

use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};

/// Node type marker.
pub struct AbortPipeline;

/// Config of [`AbortPipeline`].
#[derive(Debug, Default, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct AbortPipelineConfig {
    /// Records let through before the run fails. `0` fails on the first one.
    #[serde(default)]
    pub threshold: u64,
    /// Message the run fails with.
    #[serde(default)]
    pub message: Option<String>,
}

impl NodeSpec for AbortPipeline {
    const TYPE: &'static str = "abort_pipeline";
    const CATEGORY: Category = Category::Flow;
    const ICON: &'static str = "octagon-x";
    type Config = AbortPipelineConfig;
    const DESCRIPTION: &'static str = "Fails the run once more than `threshold` records reach it. Put it behind a check (a filter port, an error link) to stop a run that saw data it must not go on with. Records up to the threshold pass on.";
    const EXAMPLE: &'static str = r#"- id: stop
  type: abort_pipeline
  threshold: 0                  # records let through first
  message: Found orders without a customer.
"#;

    /// An empty message would leave the user with nothing to read.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        if config
            .message
            .as_deref()
            .is_some_and(|m| m.trim().is_empty())
        {
            return Err(Diagnostic::error(
                "The message can't be empty. Remove it to use the default.",
            )
            .at_path(smeltd_core::KeyPath::root().key("message")));
        }
        Ok(Box::new(Aborter {
            threshold: config.threshold,
            message: config.message,
        }))
    }
}

/// Runnable [`AbortPipeline`].
struct Aborter {
    /// Records allowed through.
    threshold: u64,
    /// Custom failure message.
    message: Option<String>,
}

impl Node for Aborter {
    /// Forwards records until the threshold, then fails with the message.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let mut left = self.threshold;
            while let Some(batch) = io.input.recv().await {
                let rows = batch.num_rows() as u64;
                if rows <= left {
                    left -= rows;
                    if !io.output.send(batch).await {
                        break;
                    }
                    continue;
                }
                // `left < rows`, which is a usize.
                let pass = usize::try_from(left).unwrap_or(0);
                if pass > 0 {
                    io.output.send(batch.slice(0, pass)).await;
                }
                return Err(self.failure());
            }
            Ok(())
        })
    }
}

impl Aborter {
    /// The problem the run fails with.
    fn failure(&self) -> Diagnostic {
        let summary = self
            .message
            .clone()
            .unwrap_or_else(|| match self.threshold {
                0 => "The pipeline was aborted: a record reached this node.".into(),
                n => format!("The pipeline was aborted: more than {n} records reached this node."),
            });
        Diagnostic::error(summary).with_detail(format!("threshold {}", self.threshold))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{ArrayRef, Int64Array, RecordBatch};
    use serde_json::json;

    use super::*;
    use crate::nodes::testing::{collect, config, io};

    /// Batch of `n` numbered records.
    fn batch(n: i64) -> RecordBatch {
        let col: ArrayRef = Arc::new(Int64Array::from_iter_values(0..n));
        RecordBatch::try_from_iter([("n", col)]).expect("batch")
    }

    /// Builds the node from a JSON config.
    fn build(v: serde_json::Value) -> Box<dyn Node> {
        AbortPipeline::build(config(v)).expect("build")
    }

    /// No records, no failure.
    #[tokio::test]
    async fn quiet_without_records() {
        assert!(
            collect(build(json!({})), Vec::new())
                .await
                .expect("run")
                .is_empty()
        );
    }

    /// The first record fails the run by default, with a plain message.
    #[tokio::test]
    async fn fails_on_first_record() {
        let d = collect(build(json!({})), vec![batch(2)])
            .await
            .expect_err("abort");
        assert_eq!(
            d.summary,
            "The pipeline was aborted: a record reached this node."
        );
        assert_eq!(d.detail.as_deref(), Some("threshold 0"));
    }

    /// Records up to the threshold pass on, also when it falls inside a batch;
    /// one more fails with the custom message.
    #[tokio::test]
    async fn passes_up_to_threshold() {
        let (tx, rx) = async_channel::bounded(4);
        for n in [2, 3, 4] {
            tx.try_send(batch(n)).expect("send");
        }
        drop(tx);
        let (io, out) = io(Some(rx));
        let d = build(json!({ "threshold": 4, "message": "Too many orders." }))
            .run(io)
            .await
            .expect_err("abort");
        assert_eq!(d.summary, "Too many orders.");
        let sent: Vec<usize> = std::iter::from_fn(|| out.try_recv().ok())
            .map(|b| b.num_rows())
            .collect();
        assert_eq!(sent, [2, 2]);
        let d = collect(build(json!({ "threshold": 5 })), vec![batch(3), batch(3)])
            .await
            .expect_err("abort");
        assert_eq!(
            d.summary,
            "The pipeline was aborted: more than 5 records reached this node."
        );
        let ok = collect(build(json!({ "threshold": 6 })), vec![batch(3), batch(3)]).await;
        assert_eq!(ok.expect("run").len(), 2);
    }

    /// Stops reading once nobody downstream listens.
    #[tokio::test]
    async fn stops_when_downstream_is_gone() {
        let (tx, rx) = async_channel::bounded(2);
        tx.try_send(batch(1)).expect("send");
        tx.try_send(batch(1)).expect("send");
        let (io, out) = io(Some(rx));
        drop(out);
        build(json!({ "threshold": 10 }))
            .run(io)
            .await
            .expect("run");
        assert_eq!(tx.len(), 1);
    }

    /// A blank message is a config problem at `message`.
    #[test]
    fn rejects_blank_message() {
        let d = AbortPipeline::build(config(json!({ "message": " " })))
            .err()
            .expect("bad");
        assert_eq!(
            d.location.path.map(|p| p.to_string()).as_deref(),
            Some("message")
        );
    }
}
