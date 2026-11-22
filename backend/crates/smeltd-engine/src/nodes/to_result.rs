//! `to_result`: hands the records it receives to the workflow task that ran
//! this pipeline. They become the task's result, which the next task reads
//! (with `from_result`, or `for_each_record` to run once per record).
//!
//! ```yaml
//! - id: keep
//!   type: to_result
//! ```
//!
//! Records are passed on unchanged too, so the node can sit in the middle of
//! a pipeline. Outside a workflow the kept records are simply dropped at the
//! end of the run.

use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::Diagnostic;

use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};

/// Node type marker.
pub struct ToResult;

/// Config of [`ToResult`]: no keys.
#[derive(Debug, Default, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ToResultConfig {}

impl NodeSpec for ToResult {
    const TYPE: &'static str = "to_result";
    const CATEGORY: Category = Category::Workflow;
    const ICON: &'static str = "package-plus";
    type Config = ToResultConfig;
    const DESCRIPTION: &'static str = "Hands the records it receives to the workflow task that ran this pipeline. They become the task's result, which the next task reads (with `from_result`, or `for_each_record` to run once per record).";
    const EXAMPLE: &'static str = r#"- id: keep
  type: to_result
"#;

    /// Nothing to check.
    fn build(_: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        Ok(Box::new(Keeper))
    }
}

/// Runnable [`ToResult`].
struct Keeper;

impl Node for Keeper {
    /// Adds every batch to the run's result (a cheap clone: columns are
    /// shared, not copied) and forwards it. Keeps reading when nobody
    /// listens downstream, since the result still wants every record.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let mut listening = true;
            while let Some(batch) = io.input.recv().await {
                io.result.add_records(batch.clone());
                if listening {
                    listening = io.output.send(batch).await;
                }
            }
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
    use crate::nodes::testing::{config, io};

    /// Batch of `n` numbered records.
    fn batch(n: i64) -> RecordBatch {
        let col: ArrayRef = Arc::new(Int64Array::from_iter_values(0..n));
        RecordBatch::try_from_iter([("n", col)]).expect("batch")
    }

    /// Runs the node on `input` and returns (sent batches, kept batches).
    /// With `listen` false the output receiver is dropped up front.
    async fn run(input: Vec<RecordBatch>, listen: bool) -> (Vec<RecordBatch>, Vec<RecordBatch>) {
        let (tx, rx) = async_channel::unbounded();
        for b in input {
            tx.try_send(b).expect("send");
        }
        drop(tx);
        let (io, out) = io(Some(rx));
        let result = Arc::clone(&io.result);
        let out = listen.then_some(out);
        ToResult::build(config(json!({})))
            .expect("build")
            .run(io)
            .await
            .expect("run");
        let mut sent = Vec::new();
        while let Some(Ok(b)) = out.as_ref().map(async_channel::Receiver::try_recv) {
            sent.push(b);
        }
        (sent, result.take().0)
    }

    /// Every batch is kept, in order, sharing its columns, and passed on.
    #[tokio::test]
    async fn keeps_and_forwards() {
        let input = vec![batch(3), batch(2)];
        let (sent, kept) = run(input.clone(), true).await;
        assert_eq!(sent, input);
        assert_eq!(kept, input);
        assert!(Arc::ptr_eq(kept[0].column(0), sent[0].column(0)));
    }

    /// Empty batches are not kept; no input keeps nothing.
    #[tokio::test]
    async fn skips_empty() {
        let (_, kept) = run(vec![batch(0), batch(1)], true).await;
        assert_eq!(kept, [batch(1)]);
        assert!(run(Vec::new(), true).await.1.is_empty());
    }

    /// With nobody listening downstream it still keeps every record.
    #[tokio::test]
    async fn keeps_when_nobody_listens() {
        let (sent, kept) = run(vec![batch(1), batch(2), batch(3)], false).await;
        assert!(sent.is_empty());
        assert_eq!(kept.iter().map(RecordBatch::num_rows).sum::<usize>(), 6);
    }

    /// Unknown keys are rejected.
    #[test]
    fn rejects_unknown_keys() {
        let r = crate::registry::Registry::builtin();
        let cfg = serde_json::from_value(json!({ "limit": 1 })).expect("map");
        assert!(r.check_node_config("t", "to_result", &cfg).is_err());
    }
}
