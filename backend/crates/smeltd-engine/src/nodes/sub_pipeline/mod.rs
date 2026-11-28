//! `sub_pipeline`: runs another pipeline file in the middle of this one.
//!
//! ```yaml
//! - id: score
//!   type: sub_pipeline
//!   pipeline: score.pipeline.yaml
//!   params: { THRESHOLD: 10 }
//! ```
//!
//! The records this node receives enter the child at its
//! `sub_pipeline_input` node; what reaches its `sub_pipeline_output` nodes
//! comes out of this node. The child runs in the same process and run, with
//! the same values and secrets plus `params:`, streaming batch by batch with
//! the same backpressure as any link. A failing child node fails this node
//! with its problem; the child's steps show under this node in the report.
//!
//! [`input`] and [`output`] are the two interface nodes, [`interface`] the
//! field checks they share.

pub mod input;
mod interface;
pub mod output;

use std::sync::Arc;

use arrow_array::RecordBatch;
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};
use smeltd_spec::Definition;

use crate::child::params::{self, ParamValue, Params};
use crate::child::{Child, Kind, first_problem};
use crate::pipeline::{LINK_CAPACITY, Node, NodeEnv, NodeFuture, NodeIo, SubPorts};
use crate::registry::{Category, NodeSpec};
use crate::report::{StepReport, StepStatus};
use crate::vars::{Prepared, RunContext};

pub use input::SubPipelineInput;
pub use output::SubPipelineOutput;

/// Node type marker.
pub struct SubPipeline;

/// Config of [`SubPipeline`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SubPipelineConfig {
    /// Pipeline file to run, relative to this pipeline file.
    pub pipeline: String,
    /// Fixed values for the child's parameters.
    #[serde(default)]
    pub params: Params,
}

impl NodeSpec for SubPipeline {
    const TYPE: &'static str = "sub_pipeline";
    const CATEGORY: Category = Category::Flow;
    const ICON: &'static str = "layers";
    type Config = SubPipelineConfig;
    const DESCRIPTION: &'static str = "Runs another pipeline file in the middle of this one: records go in at its `sub_pipeline_input` and come back from its `sub_pipeline_output`. `params` gives fixed values to its parameters.";
    const EXAMPLE: &'static str = r#"- id: score
  type: sub_pipeline
  pipeline: score.pipeline.yaml   # relative to this pipeline file
  params:
    THRESHOLD: 10
"#;

    /// Checks the parameter names; the file is read when the node runs.
    ///
    /// Field values are refused: one child run serves every record, so
    /// there is no single record to read them from.
    fn build(c: SubPipelineConfig) -> Result<Box<dyn Node>, Diagnostic> {
        if c.pipeline.trim().is_empty() {
            return Err(Diagnostic::error("Say which pipeline file to run.")
                .at_path(KeyPath::root().key("pipeline")));
        }
        params::check(&c.params)?;
        if let Some(name) = c
            .params
            .iter()
            .find_map(|(n, v)| matches!(v, ParamValue::Field { .. }).then_some(n))
        {
            return Err(Diagnostic::error(format!(
                "Parameter \"{name}\" can't read a field here: the sub-pipeline runs once for all records. Use pipeline_executor to run it per record."
            ))
            .at_path(KeyPath::root().key("params").key(name)));
        }
        Ok(Box::new(Running {
            file: c.pipeline.into(),
            params: c.params,
        }))
    }
}

/// Runnable [`SubPipeline`].
struct Running {
    /// The `pipeline` value as written, for messages.
    file: Arc<str>,
    /// Fixed values for the child's parameters.
    params: Params,
}

impl Node for Running {
    /// Loads and prepares the child, then runs it while feeding it this
    /// node's input and sending on what it hands back.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let parent = Arc::clone(&io.env);
            let values = params::resolve(&self.params, None)?;
            let child = Child::load(
                &parent.registry,
                &parent.run,
                &self.file,
                Kind::Pipeline,
                "sub_pipeline",
            )?;
            let (ctx, ready) = child.prepare(&parent.registry, values)?;
            let Definition::Pipeline(p) = &ready.def else {
                unreachable!("checked by Child::load")
            };
            if !p
                .nodes
                .iter()
                .any(|n| n.node_type == SubPipelineInput::TYPE)
            {
                tracing::warn!(step = %io.step, file = %self.file, "the sub-pipeline has no sub_pipeline_input; records given to it are not read");
            }
            let fed = Fed {
                title: "Sub-pipeline",
                file: &self.file,
                ready: &ready,
                ctx,
            };
            fed.run(&mut io, true).await
        })
    }
}

/// A prepared child pipeline about to run inside a node, wired to the
/// node's links through [`SubPorts`]. Shared with `template_injection`.
pub(crate) struct Fed<'a> {
    /// How messages name the child: `Sub-pipeline`, `Template`.
    pub title: &'static str,
    /// The file as written, for messages.
    pub file: &'a str,
    /// The child, ready to run.
    pub ready: &'a Prepared,
    /// What the child runs under.
    pub ctx: RunContext,
}

impl Fed<'_> {
    /// Runs the child, feeding it the node's input when `feed` (else its
    /// `sub_pipeline_input` gets nothing) and sending on what reaches its
    /// `sub_pipeline_output` nodes. The child's steps show under the node.
    ///
    /// # Errors
    /// The child can't be built, one of its nodes failed, or it was
    /// cancelled while this run goes on.
    pub async fn run(self, io: &mut NodeIo, feed: bool) -> Result<(), Diagnostic> {
        let Definition::Pipeline(p) = &self.ready.def else {
            unreachable!("only pipelines are fed")
        };
        let parent = Arc::clone(&io.env);
        let (in_tx, in_rx) = async_channel::bounded::<RecordBatch>(LINK_CAPACITY);
        let (out_tx, out_rx) = async_channel::bounded::<RecordBatch>(LINK_CAPACITY);
        let env = Arc::new(
            NodeEnv::new(
                Arc::clone(&parent.registry),
                Arc::new(self.ctx),
                parent.cancel.child_token(),
            )
            .with_sub(SubPorts::new(in_rx, out_tx)),
        );
        let result = Arc::clone(&io.result);
        let ready = self.ready;
        // Takes `env`, so the way back closes once the child is done.
        let work = async {
            let env = env;
            crate::run_pipeline(p, ready, &result, &env, &crate::observe::Quiet, None).await
        };
        let (input, output) = (&mut io.input, &mut io.output);
        let feed = async move {
            if !feed {
                return;
            }
            while let Some(batch) = input.recv().await {
                if in_tx.send(batch).await.is_err() {
                    break;
                }
            }
        };
        let back = async move {
            let mut listening = true;
            while let Ok(batch) = out_rx.recv().await {
                // Keep draining once nobody listens, so the child can end.
                if listening {
                    listening = output.send(batch).await;
                }
            }
        };
        let steps = {
            let both = async { tokio::join!(work, back).0 };
            tokio::pin!(both, feed);
            let mut fed = false;
            // The child may end without reading everything (it failed,
            // or has no input node); feeding then stops with it.
            loop {
                tokio::select! {
                    steps = &mut both => break steps,
                    () = &mut feed, if !fed => fed = true,
                }
            }
        };
        let (title, file) = (self.title, self.file);
        let steps = steps.map_err(|e| {
            let (summary, detail) = first_problem(&e);
            Diagnostic::error(format!("{title} \"{file}\" can't run: {summary}"))
                .with_detail(detail)
        })?;
        io.children().add(steps.clone());
        outcome(title, file, &steps, &parent)
    }
}

/// Fails with the child's first node problem, or when the child was
/// cancelled while this run goes on. `title` names the child in messages.
///
/// # Errors
/// As above.
fn outcome(
    title: &str,
    file: &str,
    steps: &[StepReport],
    parent: &NodeEnv,
) -> Result<(), Diagnostic> {
    if let Some(e) = steps.iter().find_map(|s| s.error.as_ref()) {
        let mut d = Diagnostic::error(format!("{title} \"{file}\" failed: {}", e.summary));
        d.detail = e.detail.clone();
        return Err(d);
    }
    if !parent.cancel.is_cancelled() && steps.iter().any(|s| s.status == StepStatus::Cancelled) {
        return Err(Diagnostic::error(format!(
            "{title} \"{file}\" was cancelled."
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests;
