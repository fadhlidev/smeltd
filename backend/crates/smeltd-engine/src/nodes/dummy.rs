//! `dummy`: does nothing to the records, it only passes them on. Useful as a
//! placeholder while building a pipeline, or as a joint where several links
//! meet before going on.

use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::Diagnostic;

use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};

/// Node type marker.
pub struct Dummy;

/// Config of [`Dummy`]: no keys.
#[derive(Debug, Default, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct DummyConfig {}

impl NodeSpec for Dummy {
    const TYPE: &'static str = "dummy";
    const CATEGORY: Category = Category::Flow;
    const ICON: &'static str = "circle-dashed";
    type Config = DummyConfig;
    const DESCRIPTION: &'static str = "Does nothing to the records, it only passes them on. Useful as a placeholder while building a pipeline, or as a joint where several links meet before going on.";
    const EXAMPLE: &'static str = r#"- id: join
  type: dummy
"#;

    /// Nothing to check.
    fn build(_: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        Ok(Box::new(Passer))
    }
}

/// Runnable [`Dummy`].
struct Passer;

impl Node for Passer {
    /// Forwards every batch untouched until input ends or nobody listens.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            while let Some(batch) = io.input.recv().await {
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

    /// Batches come out unchanged and in order.
    #[tokio::test]
    async fn passes_batches_on() {
        let node = Dummy::build(config(json!({}))).expect("build");
        let out = collect(node, vec![batch(3), batch(1)]).await.expect("run");
        assert_eq!(out, [batch(3), batch(1)]);
    }

    /// Without input it ends at once, sending nothing.
    #[tokio::test]
    async fn ends_without_input() {
        let node = Dummy::build(config(json!({}))).expect("build");
        assert!(collect(node, Vec::new()).await.expect("run").is_empty());
    }

    /// Stops reading once nobody downstream listens.
    #[tokio::test]
    async fn stops_when_downstream_is_gone() {
        let (tx, rx) = async_channel::bounded(2);
        tx.try_send(batch(1)).expect("send");
        tx.try_send(batch(1)).expect("send");
        let (io, out) = io(Some(rx));
        drop(out);
        Dummy::build(config(json!({})))
            .expect("build")
            .run(io)
            .await
            .expect("run");
        assert_eq!(tx.len(), 1, "second batch never read");
    }

    /// Unknown keys are rejected.
    #[test]
    fn rejects_unknown_keys() {
        let r = crate::registry::Registry::builtin();
        let cfg = serde_json::from_value(json!({ "limit": 1 })).expect("map");
        assert!(r.check_node_config("d", "dummy", &cfg).is_err());
    }
}
