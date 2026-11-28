//! `sub_pipeline_output`: where records leave a pipeline run by a
//! `sub_pipeline` node, back to that node.
//!
//! ```yaml
//! - id: out
//!   type: sub_pipeline_output
//! ```
//!
//! Records also go on along its own links, so it can sit mid-pipeline. Run
//! on its own, it only passes them on.

use smeltd_core::Diagnostic;

use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};

use super::interface::{Interface, InterfaceConfig};

/// Node type marker.
pub struct SubPipelineOutput;

impl NodeSpec for SubPipelineOutput {
    const TYPE: &'static str = "sub_pipeline_output";
    const CATEGORY: Category = Category::Flow;
    const ICON: &'static str = "log-out";
    type Config = InterfaceConfig;
    const DESCRIPTION: &'static str = "Hands records back to the `sub_pipeline` node that runs this pipeline, and passes them on along its own links. `fields` lists the fields they must have; with `only_listed`, only those go back.";
    const EXAMPLE: &'static str = r#"- id: out
  type: sub_pipeline_output
  fields:
    - { name: customer_id, type: integer }
    - { name: score, type: number }
"#;

    /// Checks the field list.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        Ok(Box::new(Leaving(Interface::new(config)?)))
    }
}

/// Runnable [`SubPipelineOutput`].
struct Leaving(Interface);

impl Node for Leaving {
    /// Checks every batch, sends it back to the calling node and on along
    /// its links. Stops once neither the caller nor a link listens.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let mut back = io.env.sub.as_ref().map(|s| s.output());
            while let Some(batch) = io.input.recv().await {
                let batch = self.0.apply(batch, "returned by")?;
                if let Some(tx) = &back
                    && tx.send(batch.clone()).await.is_err()
                {
                    back = None;
                }
                let linked = io.output.send(batch).await;
                if back.is_none() && !linked && io.env.sub.is_some() {
                    break;
                }
            }
            Ok(())
        })
    }
}
