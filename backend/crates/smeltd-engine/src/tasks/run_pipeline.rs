//! `run_pipeline`: runs a pipeline file with the same engine as `smeltd run`.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, Error};
use smeltd_spec::Definition;

use crate::registry::TaskSpec;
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
}

/// Runnable [`RunPipeline`].
struct Running {
    /// The `pipeline` value as written, for messages.
    file: Arc<str>,
}

impl TaskSpec for RunPipeline {
    const TYPE: &'static str = "run_pipeline";
    type Config = RunPipelineConfig;

    /// Keeps the file name; the file is read when the task runs, so edits
    /// made between runs (e.g. in a loop) are picked up.
    fn build(c: RunPipelineConfig) -> Result<Box<dyn Task>, Diagnostic> {
        Ok(Box::new(Running {
            file: c.pipeline.into(),
        }))
    }
}

impl Task for Running {
    /// Loads the pipeline, runs it with the workflow's values and secrets
    /// and the previous result, and fails with the first node problem if any
    /// node failed. The records and files its nodes add become the result.
    fn run(&self, cx: TaskContext) -> TaskFuture {
        let file = Arc::clone(&self.file);
        Box::pin(async move {
            let path = locate(&file, cx.run.base_dir())?;
            let src = std::fs::read_to_string(&path).map_err(|e| {
                Diagnostic::error(format!("Can't read the pipeline file \"{file}\": {e}"))
                    .with_detail(format!("{}: {e}", path.display()))
            })?;
            let cant_run = |e: Error| {
                let (summary, detail) = first_problem(&e);
                Diagnostic::error(format!("Pipeline \"{file}\" can't run: {summary}"))
                    .with_detail(detail)
            };
            let def = cx.registry.load(&src).map_err(cant_run)?;
            if !matches!(def, Definition::Pipeline(_)) {
                return Err(Diagnostic::error(format!(
                    "\"{file}\" is a workflow; run_pipeline only runs pipelines."
                ))
                .with_detail("run_pipeline target is not a pipeline"));
            }
            let dir = path.parent().unwrap_or(Path::new("")).to_path_buf();
            let ctx = (*cx.run).clone().with_definition_dir(dir);
            let ready = crate::prepare(&cx.registry, &def, &ctx).map_err(cant_run)?;
            let Definition::Pipeline(p) = &ready.def else {
                unreachable!("checked above")
            };
            // A failing node cancels the whole token it gets; a child keeps
            // that inside this pipeline, so other workflow branches go on.
            let result = Arc::new(ResultIo::new(input(&cx)));
            let steps =
                crate::run_pipeline(&cx.registry, p, &ready, &result, &cx.cancel.child_token())
                    .await
                    .map_err(cant_run)?;
            let mut done = outcome(&file, p, &steps)?;
            (done.records, done.files) = result.take();
            Ok(done)
        })
    }
}

/// What the pipeline starts from: the previous task's result, or with
/// `for_each_record` only the one record of this run (files stay).
fn input(cx: &TaskContext) -> Arc<TaskResult> {
    match &cx.record {
        None => Arc::clone(&cx.previous),
        Some(record) => Arc::new(TaskResult {
            records: vec![record.clone()],
            files: cx.previous.files.clone(),
            ..TaskResult::default()
        }),
    }
}

/// Where the pipeline file is: absolute paths as given, relative ones from
/// `base` (the workflow's folder).
///
/// # Errors
/// When the path is relative and there is no folder to start from.
fn locate(file: &str, base: Option<&Path>) -> Result<PathBuf, Diagnostic> {
    let path = Path::new(file);
    match base {
        _ if path.is_absolute() => Ok(path.to_path_buf()),
        Some(dir) => Ok(dir.join(path)),
        None => Err(Diagnostic::error(format!(
            "Can't tell where \"{file}\" is: this workflow didn't come from a file. Use an absolute path."
        ))
        .with_detail("relative pipeline path without a base folder")),
    }
}

/// Summary and detail of the first problem in `e`.
fn first_problem(e: &Error) -> (String, String) {
    match e {
        Error::InvalidDefinition(ds) => ds.first_error().map_or_else(
            || (e.to_string(), e.to_string()),
            |d| (d.summary.clone(), d.detail.clone().unwrap_or_default()),
        ),
        other => (other.to_string(), other.to_string()),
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

    /// Absolute paths are kept; relative ones need a base folder.
    #[test]
    fn locates_files() {
        let abs = std::env::temp_dir().join("p.yaml");
        let abs_s = abs.to_str().expect("utf-8");
        assert_eq!(locate(abs_s, None).expect("abs"), abs);
        assert_eq!(
            locate("p.yaml", Some(Path::new("/w"))).expect("rel"),
            Path::new("/w/p.yaml")
        );
        assert!(locate("p.yaml", None).is_err());
    }

    /// Non-definition errors still read as one line.
    #[test]
    fn first_problem_of_other_errors() {
        let e = Error::NotImplemented("x");
        assert_eq!(first_problem(&e).0, "not implemented yet: x");
        let empty = Error::InvalidDefinition(smeltd_core::Diagnostics::new());
        assert_eq!(first_problem(&empty).0, empty.to_string());
    }
}
