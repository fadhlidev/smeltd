//! `pipeline_executor` and `workflow_executor`: run a pipeline or workflow
//! file once per record or group of records.
//!
//! ```yaml
//! - id: per_customer
//!   type: pipeline_executor
//!   pipeline: load_customer.pipeline.yaml
//!   group_field: customer_id      # or group_size: 100; default: per record
//!   params:
//!     CUSTOMER: { field: customer_id }
//! ```
//!
//! Each group's records are the child's previous result (a `from_result`
//! node or task reads them); the records the child hands on (`to_result`)
//! come out of this node, group after group in arrival order. A field
//! parameter takes its value from the group's first record. When a child
//! run fails, the group's records go down the error link, or the node fails
//! without one. The child's steps show under this node in the report,
//! summed over every run.

mod group;
mod run;

use std::sync::Arc;

use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use crate::child::Kind;
use crate::child::params::{self, Params};
use crate::pipeline::Node;
use crate::registry::{Category, NodeSpec};

use group::Grouping;
use run::Executor;

/// Node type marker for running a pipeline per record or group.
pub struct PipelineExecutor;

/// Config of [`PipelineExecutor`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct PipelineExecutorConfig {
    /// Pipeline file to run, relative to this pipeline file.
    pub pipeline: String,
    /// Values for the child's parameters: fixed, or `{ field: name }` from
    /// the group's first record.
    #[serde(default)]
    pub params: Params,
    /// Records per child run; 1 (per record) when neither this nor
    /// `group_field` is set.
    #[serde(default)]
    pub group_size: Option<usize>,
    /// Start a new child run whenever this field's value changes from the
    /// record before. Sort on it first to get one run per value.
    #[serde(default)]
    #[schemars(extend("x-smeltd-widget" = "field"))]
    pub group_field: Option<String>,
}

/// Node type marker for running a workflow per record or group.
pub struct WorkflowExecutor;

/// Config of [`WorkflowExecutor`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct WorkflowExecutorConfig {
    /// Workflow file to run, relative to this pipeline file.
    pub workflow: String,
    /// Values for the child's parameters: fixed, or `{ field: name }` from
    /// the group's first record.
    #[serde(default)]
    pub params: Params,
    /// Records per child run; 1 (per record) when neither this nor
    /// `group_field` is set.
    #[serde(default)]
    pub group_size: Option<usize>,
    /// Start a new child run whenever this field's value changes from the
    /// record before. Sort on it first to get one run per value.
    #[serde(default)]
    #[schemars(extend("x-smeltd-widget" = "field"))]
    pub group_field: Option<String>,
}

impl NodeSpec for PipelineExecutor {
    const TYPE: &'static str = "pipeline_executor";
    const CATEGORY: Category = Category::Flow;
    const ICON: &'static str = "repeat";
    // Groups follow arrival order; copies would split and reorder them.
    const SINGLE_COPY: bool = true;
    type Config = PipelineExecutorConfig;
    const DESCRIPTION: &'static str = "Runs a pipeline file once per record, per `group_size` records, or per run of records sharing `group_field`. The group's records are the child's previous result; what it hands on with `to_result` comes out of this node.";
    const EXAMPLE: &'static str = r#"- id: per_customer
  type: pipeline_executor
  pipeline: load_customer.pipeline.yaml
  group_field: customer_id
  params:
    CUSTOMER: { field: customer_id }
"#;

    /// Checks the file name, parameter names and grouping.
    fn build(c: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        let grouping = Grouping {
            group_size: c.group_size,
            group_field: c.group_field,
        };
        executor(Kind::Pipeline, "pipeline", c.pipeline, c.params, grouping)
    }
}

impl NodeSpec for WorkflowExecutor {
    const TYPE: &'static str = "workflow_executor";
    const CATEGORY: Category = Category::Flow;
    const ICON: &'static str = "workflow";
    // Groups follow arrival order; copies would split and reorder them.
    const SINGLE_COPY: bool = true;
    type Config = WorkflowExecutorConfig;
    const DESCRIPTION: &'static str = "Runs a workflow file once per record, per `group_size` records, or per run of records sharing `group_field`. The group's records are the workflow's starting result; the records its branches end with come out of this node.";
    const EXAMPLE: &'static str = r#"- id: per_region
  type: workflow_executor
  workflow: region.workflow.yaml
  group_field: region
  params:
    REGION: { field: region }
"#;

    /// Checks the file name, parameter names and grouping.
    fn build(c: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        let grouping = Grouping {
            group_size: c.group_size,
            group_field: c.group_field,
        };
        executor(Kind::Workflow, "workflow", c.workflow, c.params, grouping)
    }
}

/// Shared build of both executors; `key` is the config key of the file.
///
/// # Errors
/// An empty file name, a bad parameter, or bad grouping.
fn executor(
    kind: Kind,
    key: &str,
    file: String,
    params: Params,
    grouping: Grouping,
) -> Result<Box<dyn Node>, Diagnostic> {
    if file.trim().is_empty() {
        return Err(Diagnostic::error(format!("Say which {key} file to run."))
            .at_path(KeyPath::root().key(key)));
    }
    params::check(&params)?;
    group::Grouper::new(&grouping)?;
    Ok(Box::new(Executor {
        kind,
        file: file.into(),
        params: Arc::new(params),
        grouping,
    }))
}

#[cfg(test)]
mod tests;
