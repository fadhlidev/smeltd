//! `run_pipeline`: runs a pipeline file with the same engine as `smeltd run`.
//!
//! `params:` hands values to the pipeline's parameters; with
//! `for_each_record`, `{ field: name }` takes them from the record.

use std::sync::Arc;

use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::Diagnostic;
use smeltd_spec::Definition;

use crate::child::params::{self, Params};
use crate::child::{Child, Kind, first_problem};
use crate::pipeline::NodeEnv;
use crate::registry::{Category, TaskSpec};
use crate::report::{StepReport, StepStatus};
use crate::result::ResultIo;
use crate::workflow::{Task, TaskContext, TaskFuture, TaskResult};

/// `run_pipeline`: runs a pipeline file.
pub struct RunPipeline;

/// Config of [`RunPipeline`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct RunPipelineConfig {
    /// Pipeline file, relative to this workflow file.
    pub pipeline: String,
    /// Values for the pipeline's parameters: fixed values, or `{ field: name }`
    /// to take a field of the record with `for_each_record`.
    #[serde(default)]
    pub params: Params,
}

/// Runnable [`RunPipeline`].
struct Running {
    /// The `pipeline` value as written, for messages.
    file: Arc<str>,
    /// Values for the pipeline's parameters.
    params: Arc<Params>,
}

impl TaskSpec for RunPipeline {
    const TYPE: &'static str = "run_pipeline";
    const CATEGORY: Category = Category::General;
    const ICON: &'static str = "route";
    type Config = RunPipelineConfig;
    const DESCRIPTION: &'static str = "Runs a pipeline file with the same engine as `smeltd run`.";
    const EXAMPLE: &'static str = r#"- id: load
  type: run_pipeline
  pipeline: load_orders.pipeline.yaml   # relative to the workflow file
  params:
    DAY: "${today}"
"#;

    /// Keeps the file name; the file is read when the task runs, so edits
    /// made between runs (e.g. in a loop) are picked up.
    fn build(c: RunPipelineConfig) -> Result<Box<dyn Task>, Diagnostic> {
        params::check(&c.params)?;
        Ok(Box::new(Running {
            file: c.pipeline.into(),
            params: Arc::new(c.params),
        }))
    }
}

impl Task for Running {
    /// Loads the pipeline, runs it with the workflow's values and secrets
    /// and the previous result, and fails with the first node problem if any
    /// node failed. The records and files its nodes add become the result.
    fn run(&self, cx: TaskContext) -> TaskFuture {
        let file = Arc::clone(&self.file);
        let params = Arc::clone(&self.params);
        Box::pin(async move {
            let values = params::resolve(&params, cx.record.as_ref().map(|r| (r, 0)))?;
            let child = Child::load(&cx.registry, &cx.run, &file, Kind::Pipeline, "run_pipeline")?;
            let (ctx, ready) = child.prepare(&cx.registry, values)?;
            let Definition::Pipeline(p) = &ready.def else {
                unreachable!("checked by Child::load")
            };
            // A failing node cancels the whole token it gets; a child keeps
            // that inside this pipeline, so other workflow branches go on.
            let result = Arc::new(ResultIo::new(input(&cx)));
            let env = Arc::new(NodeEnv::new(
                Arc::clone(&cx.registry),
                Arc::new(ctx),
                cx.cancel.child_token(),
            ));
            let steps = crate::run_pipeline(p, &ready, &result, &env, &crate::observe::Quiet, None)
                .await
                .map_err(|e| {
                    let (summary, detail) = first_problem(&e);
                    Diagnostic::error(format!("Pipeline \"{file}\" can't run: {summary}"))
                        .with_detail(detail)
                })?;
            cx.children.add(steps.clone());
            let mut done = outcome(&file, p, &steps)?;
            (done.records, done.files) = result.take();
            Ok(done)
        })
    }
}

/// What the pipeline starts from: the previous task's result, or with
/// `for_each_record` only the one record of this run (files stay).
pub(super) fn input(cx: &TaskContext) -> Arc<TaskResult> {
    match &cx.record {
        None => Arc::clone(&cx.previous),
        Some(record) => Arc::new(TaskResult {
            records: vec![record.clone()],
            files: cx.previous.files.clone(),
            ..TaskResult::default()
        }),
    }
}

/// The task's result from the node reports: records read by the source
/// nodes, received by the end nodes, and rejected anywhere; a failure with
/// the first node problem if any node failed.
fn outcome(
    file: &str,
    p: &smeltd_spec::Pipeline,
    steps: &[StepReport],
) -> Result<TaskResult, Diagnostic> {
    if let Some(e) = steps.iter().find_map(|s| s.error.as_ref()) {
        let mut d = Diagnostic::error(format!("Pipeline \"{file}\" failed: {}", e.summary));
        d.detail = e.detail.clone();
        return Err(d);
    }
    if steps.iter().any(|s| s.status == StepStatus::Cancelled) {
        return Err(Diagnostic::error(format!(
            "Pipeline \"{file}\" was cancelled."
        )));
    }
    let leads_in = |id: &str| p.links.iter().any(|l| l.to == id);
    let leads_out = |id: &str| p.links.iter().any(|l| l.from == id);
    let sum = |keep: &dyn Fn(&StepReport) -> bool, n: fn(&StepReport) -> u64| {
        steps.iter().filter(|s| keep(s)).map(n).sum()
    };
    Ok(TaskResult {
        records_in: sum(&|s| !leads_in(&s.id), |s| s.records_out),
        records_out: sum(&|s| !leads_out(&s.id), |s| s.records_in),
        records_error: sum(&|_| true, |s| s.records_error),
        ..TaskResult::default()
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A failing node fails the task with its problem; a cancelled one says so.
    #[test]
    fn outcome_of_failed_and_cancelled() {
        let p: smeltd_spec::Pipeline = serde_json::from_value(serde_json::json!({
            "apiVersion": "smeltd/v1", "name": "p", "nodes": []
        }))
        .expect("pipeline");
        let s = StepReport {
            id: "x".into(),
            step_type: "dummy".into(),
            status: StepStatus::Cancelled,
            records_in: 0,
            records_out: 0,
            records_error: 0,
            records_per_sec: 0.0,
            duration_ms: 0,
            runs: None,
            error: None,
            retries: Vec::new(),
            children: None,
        };
        let e = outcome("f.yaml", &p, &[s]).expect_err("cancelled");
        assert_eq!(e.summary, "Pipeline \"f.yaml\" was cancelled.");
    }
}
