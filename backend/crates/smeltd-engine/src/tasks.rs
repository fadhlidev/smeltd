//! Built-in workflow task types. Only their configs exist so far: files using
//! them can be checked, and running a workflow says it isn't supported yet.

use schemars::JsonSchema;
use serde::Deserialize;

use crate::registry::{Registry, TaskSpec};

/// `start`: where a workflow begins.
pub struct Start;

/// `success`: ends the workflow as succeeded.
pub struct Success;

/// Config of tasks that take no settings.
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct NoConfig {}

impl TaskSpec for Start {
    const TYPE: &'static str = "start";
    type Config = NoConfig;
}

impl TaskSpec for Success {
    const TYPE: &'static str = "success";
    type Config = NoConfig;
}

/// `run_pipeline`: runs a pipeline file.
pub struct RunPipeline;

/// Config of [`RunPipeline`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct RunPipelineConfig {
    /// Pipeline file, relative to this workflow file.
    pub pipeline: String,
}

impl TaskSpec for RunPipeline {
    const TYPE: &'static str = "run_pipeline";
    type Config = RunPipelineConfig;
}

/// `abort`: ends the workflow as failed.
pub struct Abort;

/// Config of [`Abort`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct AbortConfig {
    /// Why the workflow stopped, shown in the run report.
    #[serde(default)]
    pub message: Option<String>,
}

impl TaskSpec for Abort {
    const TYPE: &'static str = "abort";
    type Config = AbortConfig;
}

/// Adds every built-in task type to `r`.
pub(crate) fn register(r: &mut Registry) {
    r.register_task::<Start>()
        .register_task::<RunPipeline>()
        .register_task::<Success>()
        .register_task::<Abort>();
}
