//! `sub_pipeline_input`: where records given by a `sub_pipeline` node enter
//! the pipeline it runs.
//!
//! ```yaml
//! - id: in
//!   type: sub_pipeline_input
//!   fields: [{ name: customer_id, type: integer }]
//! ```
//!
//! Run on its own (not from a `sub_pipeline` node), it sends nothing, so a
//! sub-pipeline can still be checked and previewed by itself.

use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};

use super::interface::{Interface, InterfaceConfig};
use smeltd_core::Diagnostic;

/// Node type marker.
pub struct SubPipelineInput;

impl NodeSpec for SubPipelineInput {
    const TYPE: &'static str = "sub_pipeline_input";
    const CATEGORY: Category = Category::Flow;
    const ICON: &'static str = "log-in";
    // One copy takes the calling node's records; a second would get none.
    const SINGLE_COPY: bool = true;
    type Config = InterfaceConfig;
    const DESCRIPTION: &'static str = "Where the records a `sub_pipeline` node gives enter this pipeline. `fields` lists the fields they must have; with `only_listed`, only those go on.";
    const EXAMPLE: &'static str = r#"- id: in
  type: sub_pipeline_input
  fields:
    - { name: customer_id, type: integer }
"#;

    /// Checks the field list.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        Ok(Box::new(Entering(Interface::new(config)?)))
    }
}

/// Runnable [`SubPipelineInput`].
struct Entering(Interface);

impl Node for Entering {
    /// Passes on every batch the calling node gives, checked against the
    /// interface, until it has given all of them or nobody listens.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let Some(rx) = io.env.sub.as_ref().and_then(|s| s.take_input()) else {
                tracing::debug!(step = %io.step, "not run as a sub-pipeline; no records");
                return Ok(());
            };
            while let Ok(batch) = rx.recv().await {
                let batch = self.0.apply(batch, "given to")?;
                if !io.output.send(batch).await {
                    break;
                }
            }
            Ok(())
        })
    }
}
