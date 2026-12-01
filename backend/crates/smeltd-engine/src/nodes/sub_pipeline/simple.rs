//! `sub_pipeline_simple`: runs another pipeline file in the middle of this
//! one, renaming fields between the names this pipeline uses and the names
//! the child expects.
//!
//! ```yaml
//! - id: tag
//!   type: sub_pipeline_simple
//!   pipeline: tag.pipeline.yaml
//!   params: { TAG: nightly }
//!   inputs:  [{ field: order_id, as: id }]
//!   outputs: [{ field: id, as: order_id }]
//! ```
//!
//! It runs like `sub_pipeline`, with two differences: the child must have
//! exactly one `sub_pipeline_input` and one `sub_pipeline_output`, and the
//! fields listed under `inputs` and `outputs` are renamed as records cross.
//! Fields not listed cross with their own names. A rename only puts a new
//! name on the same values; nothing is copied.

use std::sync::Arc;

use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};
use smeltd_spec::Definition;

use super::rename::Rename;
use super::{Fed, Renamer, Renames, SubPipelineInput, SubPipelineOutput, fixed_params};
use crate::child::params::{self, Params};
use crate::child::{Child, Kind};
use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};

/// Node type marker.
pub struct SubPipelineSimple;

/// Config of [`SubPipelineSimple`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SubPipelineSimpleConfig {
    /// Pipeline file to run, relative to this pipeline file.
    pub pipeline: String,
    /// Fixed values for the child's parameters.
    #[serde(default)]
    pub params: Params,
    /// Fields renamed from this pipeline's names to the child's names as
    /// records go in. Fields not listed go in as they are.
    #[serde(default)]
    pub inputs: Vec<Rename>,
    /// Fields renamed from the child's names back to this pipeline's names
    /// as records come out. Fields not listed come out as they are.
    #[serde(default)]
    pub outputs: Vec<Rename>,
}

impl NodeSpec for SubPipelineSimple {
    const TYPE: &'static str = "sub_pipeline_simple";
    const CATEGORY: Category = Category::Flow;
    const ICON: &'static str = "layers";
    type Config = SubPipelineSimpleConfig;
    const DESCRIPTION: &'static str = "Runs another pipeline file with one `sub_pipeline_input` and one `sub_pipeline_output` in the middle of this one. `inputs` renames fields to the names the child expects, `outputs` renames what it hands back; other fields keep their names.";
    const EXAMPLE: &'static str = r#"- id: tag
  type: sub_pipeline_simple
  pipeline: tag.pipeline.yaml   # relative to this pipeline file
  params:
    TAG: nightly
  inputs:
    - { field: order_id, as: id }   # this pipeline's name -> child's name
  outputs:
    - { field: id, as: order_id }   # child's name -> this pipeline's name
"#;

    /// Checks the file, parameters and renames; the file is read when the
    /// node runs.
    fn build(c: SubPipelineSimpleConfig) -> Result<Box<dyn Node>, Diagnostic> {
        if c.pipeline.trim().is_empty() {
            return Err(Diagnostic::error("Say which pipeline file to run.")
                .at_path(KeyPath::root().key("pipeline")));
        }
        fixed_params(&c.params)?;
        let into = Renamer::new("inputs", c.inputs)?;
        let back = Renamer::new("outputs", c.outputs)?;
        Ok(Box::new(Running {
            file: c.pipeline.into(),
            params: c.params,
            renames: Renames { into, back },
        }))
    }
}

/// Runnable [`SubPipelineSimple`].
struct Running {
    /// The `pipeline` value as written, for messages.
    file: Arc<str>,
    /// Fixed values for the child's parameters.
    params: Params,
    /// Renames on the way in and out.
    renames: Renames,
}

impl Node for Running {
    /// Loads the child, checks it has one input and one output node, then
    /// runs it while feeding it this node's input renamed and sending on
    /// what it hands back renamed.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let parent = Arc::clone(&io.env);
            let values = params::resolve(&self.params, None)?;
            let child = Child::load(
                &parent.registry,
                &parent.run,
                &self.file,
                Kind::Pipeline,
                SubPipelineSimple::TYPE,
            )?;
            if let Definition::Pipeline(p) = &child.def {
                one_each(&self.file, p.nodes.iter().map(|n| n.node_type.as_str()))?;
            }
            let (ctx, ready) = child.prepare(&parent.registry, values)?;
            let fed = Fed {
                title: "Sub-pipeline",
                file: &self.file,
                ready: &ready,
                ctx,
                renames: self.renames,
            };
            fed.run(&mut io, true).await
        })
    }
}

/// Fails unless `types` (the child's node types) hold exactly one
/// `sub_pipeline_input` and one `sub_pipeline_output`: with none the
/// records would have no way in or out, with more the renames would not
/// say which one they mean.
///
/// # Errors
/// As above, naming `file`.
fn one_each<'a>(file: &str, types: impl Iterator<Item = &'a str>) -> Result<(), Diagnostic> {
    let (mut ins, mut outs) = (0_usize, 0_usize);
    for t in types {
        ins += usize::from(t == SubPipelineInput::TYPE);
        outs += usize::from(t == SubPipelineOutput::TYPE);
    }
    for (n, ty) in [
        (ins, SubPipelineInput::TYPE),
        (outs, SubPipelineOutput::TYPE),
    ] {
        if n != 1 {
            return Err(Diagnostic::error(format!(
                "Sub-pipeline \"{file}\" needs exactly one {ty} node, it has {n}."
            ))
            .with_detail("use sub_pipeline for a child with several, or none")
            .at_path(KeyPath::root().key("pipeline")));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// One input and one output pass; other nodes don't matter.
    #[test]
    fn one_each_passes() {
        let types = ["sub_pipeline_input", "add_constants", "sub_pipeline_output"];
        assert!(one_each("c.yaml", types.into_iter()).is_ok());
    }

    /// No input, two outputs or none at all are refused, naming the type.
    #[test]
    fn one_each_refuses_other_counts() {
        let cases: [(&[&str], &str); 3] = [
            (
                &["sub_pipeline_output"],
                "one sub_pipeline_input node, it has 0",
            ),
            (
                &[
                    "sub_pipeline_input",
                    "sub_pipeline_output",
                    "sub_pipeline_output",
                ],
                "one sub_pipeline_output node, it has 2",
            ),
            (&[], "it has 0"),
        ];
        for (types, text) in cases {
            let e = one_each("c.yaml", types.iter().copied()).expect_err("refused");
            assert!(e.summary.contains(text), "{}", e.summary);
            assert!(e.summary.contains("\"c.yaml\""), "{}", e.summary);
        }
    }
}
