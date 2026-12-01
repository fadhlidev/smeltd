//! `template_injection`: fills step configs of a template pipeline from the
//! records it receives, then runs it (or saves it, or both).
//!
//! ```yaml
//! - id: load_any_table
//!   type: template_injection
//!   template: copy_table.pipeline.yaml
//!   inject:
//!     - { node: read, key: table, field: source_table }
//!     - { node: pick, key: fields, each: { name: column } }
//!   save_to: out/copy_orders.pipeline.yaml   # optional
//! ```
//!
//! The incoming records are metadata: every one is read before the template
//! runs, and none is passed on. What reaches the template's
//! `sub_pipeline_output` nodes comes out of this node; the template's steps
//! show under it in the report. Values taken from records stay literal text:
//! a `${` in a record never reaches a variable or secret of the run.
//!
//! [`inject`] holds the entries and how they fill a config.

mod inject;

use std::sync::Arc;

use arrow_array::RecordBatch;
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};
use smeltd_spec::Definition;

use crate::child::params::{self, Params};
use crate::child::{Child, Kind};
use crate::nodes::sub_pipeline::{Fed, Renames};
use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};

pub use inject::Inject;

/// Node type marker.
pub struct TemplateInjection;

/// Config of [`TemplateInjection`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct TemplateInjectionConfig {
    /// Template pipeline file, relative to this pipeline file. Its step
    /// configs may be left incomplete where they are filled in.
    pub template: String,
    /// Settings filled in from the incoming records.
    #[serde(default)]
    pub inject: Vec<Inject>,
    /// Values for the template's parameters: fixed, or `{ field: name }`
    /// from the first record.
    #[serde(default)]
    pub params: Params,
    /// File to write the filled-in template to, relative to this pipeline
    /// file.
    #[serde(default)]
    pub save_to: Option<String>,
    /// Run the filled-in template. Turn off to only save it.
    #[serde(default = "yes")]
    pub run: bool,
}

/// Serde default of [`TemplateInjectionConfig::run`].
fn yes() -> bool {
    true
}

impl NodeSpec for TemplateInjection {
    const TYPE: &'static str = "template_injection";
    const CATEGORY: Category = Category::Flow;
    const ICON: &'static str = "syringe";
    // Copies would each run the template with part of the metadata.
    const SINGLE_COPY: bool = true;
    type Config = TemplateInjectionConfig;
    const DESCRIPTION: &'static str = "Fills settings of a template pipeline from the incoming records, then runs it. `inject` says which node and setting gets which field: the first record's value, a list over every record (`list`), or one entry per record (`each`). What reaches the template's `sub_pipeline_output` comes out; `save_to` also writes the filled-in file.";
    const EXAMPLE: &'static str = r#"- id: load_any_table
  type: template_injection
  template: copy_table.pipeline.yaml   # relative to this pipeline file
  inject:
    - { node: read, key: table, field: source_table }
    - { node: pick, key: fields, each: { name: column } }
  save_to: out/filled.pipeline.yaml    # optional
"#;

    /// Checks the file names, entries and parameter names; the template is
    /// read when the node runs.
    fn build(c: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        if c.template.trim().is_empty() {
            return Err(
                Diagnostic::error("Say which template pipeline file to fill in.")
                    .at_path(KeyPath::root().key("template")),
            );
        }
        if c.save_to.as_deref().is_some_and(|s| s.trim().is_empty()) {
            return Err(Diagnostic::error("Say which file to save the template to.")
                .at_path(KeyPath::root().key("save_to")));
        }
        if !c.run && c.save_to.is_none() {
            return Err(Diagnostic::error(
                "With \"run: false\" nothing happens. Set \"save_to\" or let the template run.",
            )
            .at_path(KeyPath::root().key("run")));
        }
        inject::check(&c.inject)?;
        params::check(&c.params)?;
        Ok(Box::new(Running {
            file: c.template.into(),
            inject: c.inject,
            params: c.params,
            save_to: c.save_to,
            run: c.run,
        }))
    }
}

/// Runnable [`TemplateInjection`].
struct Running {
    /// The `template` value as written, for messages.
    file: Arc<str>,
    /// What to fill in.
    inject: Vec<Inject>,
    /// Values for the template's parameters.
    params: Params,
    /// Where to save the filled-in template.
    save_to: Option<String>,
    /// Whether to run it.
    run: bool,
}

impl Node for Running {
    /// Reads every incoming record, fills in the template, saves and runs it.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let env = Arc::clone(&io.env);
            let mut records: Vec<RecordBatch> = Vec::new();
            while let Some(b) = io.input.recv().await {
                if b.num_rows() > 0 {
                    records.push(b);
                }
            }
            let mut child = Child::load_template(
                &env.run,
                &self.file,
                Kind::Pipeline,
                TemplateInjection::TYPE,
            )?;
            let Definition::Pipeline(p) = &mut child.def else {
                unreachable!("checked by Child::load_template")
            };
            inject::apply(p, &self.inject, &records)?;
            if let Some(to) = &self.save_to {
                save(&io, to, &child.def).await?;
            }
            if !self.run {
                return Ok(());
            }
            let first = records.first().map(|b| (b, 0));
            let values = params::resolve(&self.params, first)?;
            let (ctx, ready) = child.prepare(&env.registry, values)?;
            let fed = Fed {
                title: "Template",
                file: &self.file,
                ready: &ready,
                ctx,
                renames: Renames::default(),
            };
            fed.run(&mut io, false).await
        })
    }
}

/// Writes `def` as canonical YAML to `to`, relative to the definition.
///
/// # Errors
/// The file can't be placed or written, at `save_to`.
async fn save(io: &NodeIo, to: &str, def: &Definition) -> Result<(), Diagnostic> {
    let at = KeyPath::root().key("save_to");
    let path = io.vars.locate(to).map_err(|d| d.at_path(at.clone()))?;
    let text = smeltd_spec::fmt::to_yaml(def)?;
    tokio::fs::write(&path, text).await.map_err(|e| {
        Diagnostic::error(format!(
            "Can't save the filled-in template to \"{to}\": {e}"
        ))
        .with_detail(format!("{}: {e}", path.display()))
        .at_path(at)
    })
}

#[cfg(test)]
mod tests;
