//! `single_threader`: runs a referenced sub-pipeline sequentially in
//! single-batch slices, guaranteeing deterministic single-threaded ordering.

use std::sync::Arc;

use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use super::sub_pipeline::{SubPipeline, SubPipelineConfig};
use crate::child::params::Params;
use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};

/// Node type marker for `single_threader`.
pub struct SingleThreader;

/// Config of [`SingleThreader`].
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SingleThreaderConfig {
    /// Sub-pipeline YAML file path to run sequentially.
    pub pipeline: String,
    /// Maximum rows per sequential batch slice (default `1000`).
    #[serde(default = "default_batch_size")]
    pub batch_size: usize,
    /// Fixed parameter values passed to the sub-pipeline.
    #[serde(default)]
    pub params: Params,
}

/// Default batch size `1000`.
fn default_batch_size() -> usize {
    1000
}

impl NodeSpec for SingleThreader {
    const TYPE: &'static str = "single_threader";
    const CATEGORY: Category = Category::Flow;
    const ICON: &'static str = "arrow-right-circle";
    type Config = SingleThreaderConfig;
    const DESCRIPTION: &'static str = "Executes a referenced sub-pipeline in deterministic single-threaded sequential batch slices.";
    const EXAMPLE: &'static str = r#"- id: sequential_sub
  type: single_threader
  pipeline: enrich.pipeline.yaml
  batch_size: 500
"#;

    /// Validates non-blank `pipeline` and positive `batch_size`, delegating sub-pipeline setup to [`SubPipeline`].
    fn build(c: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        if c.pipeline.trim().is_empty() {
            return Err(Diagnostic::error("`pipeline` must not be blank.")
                .at_path(KeyPath::root().key("pipeline")));
        }
        if c.batch_size == 0 {
            return Err(Diagnostic::error("`batch_size` must be greater than 0.")
                .at_path(KeyPath::root().key("batch_size")));
        }
        let inner = SubPipeline::build(SubPipelineConfig {
            pipeline: c.pipeline,
            params: c.params,
        })?;
        Ok(Box::new(SingleThreadRunner {
            inner,
            batch_size: c.batch_size,
        }))
    }
}

/// Runnable form of [`SingleThreader`].
struct SingleThreadRunner {
    /// Underlying sub-pipeline node.
    inner: Box<dyn Node>,
    /// Configured batch slice size.
    batch_size: usize,
}

impl Node for SingleThreadRunner {
    /// Slices incoming batches to `batch_size` sequentially and feeds them through the sub-pipeline.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let batch_size = self.batch_size;
            let inner = self.inner;
            let (tx, rx) = async_channel::bounded(1);

            let child_io = NodeIo {
                step: Arc::clone(&io.step),
                input: crate::pipeline::Input::new(Some(rx), Arc::default()),
                streams: Vec::new(),
                info: io.info,
                output: io.output,
                result: io.result,
                vars: io.vars,
                env: Arc::clone(&io.env),
            };

            let feed = async move {
                while let Some(batch) = io.input.recv().await {
                    if io.env.cancel.is_cancelled() {
                        break;
                    }
                    let mut offset = 0;
                    while offset < batch.num_rows() {
                        let len = (batch.num_rows() - offset).min(batch_size);
                        let slice = batch.slice(offset, len);
                        if tx.send(slice).await.is_err() {
                            return;
                        }
                        offset += len;
                    }
                }
            };

            let (_, res) = tokio::join!(feed, inner.run(child_io));
            res
        })
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::nodes::testing::config;

    #[test]
    fn validates_pipeline_and_batch_size() {
        assert!(
            SingleThreader::build(config(json!({
                "pipeline": "",
                "batch_size": 100
            })))
            .is_err()
        );
        assert!(
            SingleThreader::build(config(json!({
                "pipeline": "child.pipeline.yaml",
                "batch_size": 0
            })))
            .is_err()
        );
        assert!(
            SingleThreader::build(config(json!({
                "pipeline": "child.pipeline.yaml",
                "batch_size": 250
            })))
            .is_ok()
        );
    }
}
