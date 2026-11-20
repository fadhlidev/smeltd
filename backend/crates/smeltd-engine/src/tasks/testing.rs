//! Helpers for workflow task tests: a project folder with connection
//! files, a run context holding a secret, and one-task workflow runs.

use std::path::{Path, PathBuf};

use serde_json::Value;
use smeltd_spec::Definition;
use tokio_util::sync::CancellationToken;

use crate::registry::TaskSpec;
use crate::secrets::Secrets;
use crate::{Registry, RunContext, RunReport, run_with};

/// A project folder `tag` with `connections/<name>.yaml` for each
/// `(name, text)`.
pub(crate) fn project(tag: &str, files: &[(&str, String)]) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("smeltd-dbtask-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(dir.join("connections")).expect("mkdir");
    for (name, text) in files {
        let path = dir.join("connections").join(format!("{name}.yaml"));
        std::fs::write(path, text).expect("write");
    }
    dir
}

/// A run context for project `dir` whose secret `PW` is `pw-hidden-42`.
pub(crate) fn context(dir: &Path) -> RunContext {
    let secrets = Secrets::new(
        [("SMELTD_SECRET_PW".to_owned(), "pw-hidden-42".to_owned())],
        None,
    );
    RunContext::new()
        .with_process_env(std::iter::empty::<(String, String)>())
        .with_project_dir(dir)
        .with_secrets(secrets)
}

/// Runs a workflow of a start task and `task` (a YAML flow mapping with
/// id `t`) in `dir`.
pub(crate) async fn run(dir: &Path, task: &str) -> RunReport {
    let def = Definition::parse(&format!(
        "apiVersion: smeltd/v1\nkind: Workflow\nname: w\n\
         tasks: [{{ id: s, type: start }}, {task}]\nedges: [{{ from: s, to: t }}]\n"
    ))
    .expect("workflow parses");
    run_with(
        &Registry::builtin(),
        &def,
        &context(dir),
        &CancellationToken::new(),
    )
    .await
    .expect("run")
}

/// The problem of task `t` (the second) in `r`.
pub(crate) fn problem(r: &RunReport) -> String {
    let d = r.steps[1].error.as_ref().expect("problem");
    format!("{} {}", d.summary, d.detail.clone().unwrap_or_default())
}

/// Summary and config path of the build problem of task `T` for `config`.
pub(crate) fn error<T: TaskSpec>(config: Value) -> (String, String) {
    let c = serde_json::from_value(config).expect("config shape");
    match T::build(c) {
        Ok(_) => panic!("expected an error"),
        Err(d) => (d.summary, d.location.path.expect("path").to_string()),
    }
}
