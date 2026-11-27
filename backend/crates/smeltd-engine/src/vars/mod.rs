//! Values for `${...}` references in step configs, and the per-run context
//! they come from.
//!
//! A `${NAME}` takes the first value found in this order:
//! 0. a value set earlier in the run (`set_variables`),
//! 1. the value given for the run (`smeltd run --param NAME=...`, API query),
//! 2. the environment file (`env/<name>.yaml`) chosen for the run,
//! 3. the process environment (except `SMELTD_*`),
//! 4. the parameter's `default`.
//!
//! Declared parameters are converted to their type; a required parameter with
//! no value stops the run. Built-ins (`${run.id}`, `${today}`, ...) can't be
//! overridden. Parsing lives in [`smeltd_spec::vars`]; this module only
//! decides values.

mod expand;
mod open;
mod scope;

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::{DateTime, FixedOffset, Local};
use serde_json::Value;
use smeltd_core::Diagnostic;
use smeltd_spec::vars::{BUILTINS, is_identifier};

pub(crate) use expand::{Hider, Prepared, awaits_value, prepare};
pub use open::OpenedConnection;
pub use scope::RunVars;

use crate::secrets::Secrets;

/// Process variables with this prefix configure smeltd and are never visible
/// to `${...}`.
pub(crate) const RESERVED_PREFIX: &str = "SMELTD_";

/// Everything a run's `${...}` references can read, besides the definition.
#[derive(Debug, Clone)]
pub struct RunContext {
    /// Unique id of this run (time-ordered UUID v7), also in the report.
    pub run_id: String,
    /// When the run started, in local time. `${today}` is its date.
    started: DateTime<FixedOffset>,
    /// Values given for the run, by name. Highest priority.
    params: BTreeMap<String, Value>,
    /// Name of the chosen environment (`${env.name}`), if any.
    env_name: Option<String>,
    /// Variables of the chosen environment file.
    env_vars: BTreeMap<String, Value>,
    /// Process environment variables.
    process_env: BTreeMap<String, String>,
    /// Project folder (`${project.dir}`), if known.
    project_dir: Option<PathBuf>,
    /// Folder of the file being run, if it came from a file.
    definition_dir: Option<PathBuf>,
    /// Where `${secret:NAME}` values come from.
    secrets: Secrets,
    /// Values set by steps during the run, shared by every clone of this
    /// context so later steps see them. Highest priority after built-ins.
    set: Arc<Mutex<BTreeMap<String, Value>>>,
    /// Definition files being run by a parent step (`run_workflow`,
    /// `sub_pipeline`, ...), outermost first, so a file that runs itself is
    /// caught.
    running: Vec<PathBuf>,
    /// Run-wide timeout given for this run (`--timeout`, API `timeout`); it
    /// wins over the definition's `timeout:`.
    timeout: Option<Duration>,
}

impl Default for RunContext {
    /// Same as [`RunContext::new`].
    fn default() -> Self {
        Self::new()
    }
}

impl RunContext {
    /// A new run: fresh id, started now, reading the process environment, no
    /// given values and no environment file.
    pub fn new() -> Self {
        Self {
            run_id: uuid::Uuid::now_v7().to_string(),
            started: Local::now().fixed_offset(),
            params: BTreeMap::new(),
            env_name: None,
            env_vars: BTreeMap::new(),
            process_env: BTreeMap::new(),
            project_dir: None,
            definition_dir: None,
            secrets: Secrets::new(std::env::vars(), None),
            set: Arc::default(),
            running: Vec::new(),
            timeout: None,
        }
        .with_process_env(std::env::vars())
    }

    /// Sets the values given for this run (they win over everything else).
    #[must_use]
    pub fn with_params(mut self, params: impl IntoIterator<Item = (String, Value)>) -> Self {
        self.params = params.into_iter().collect();
        self
    }

    /// Adds values given for this run on top of the ones it has; a name given
    /// twice takes the new value. A parent step uses it to hand parameters to
    /// the definition it runs.
    #[must_use]
    pub fn with_more_params(mut self, params: impl IntoIterator<Item = (String, Value)>) -> Self {
        self.params.extend(params);
        self
    }

    /// Chooses an environment: its name and the variables of its file.
    #[must_use]
    pub fn with_env(mut self, name: impl Into<String>, vars: BTreeMap<String, Value>) -> Self {
        self.env_name = Some(name.into());
        self.env_vars = vars;
        self
    }

    /// Replaces the process environment (tests, or callers that filter it).
    /// `SMELTD_*` variables configure smeltd itself and may hold secrets, so
    /// they are always left out.
    #[must_use]
    pub fn with_process_env(mut self, vars: impl IntoIterator<Item = (String, String)>) -> Self {
        self.process_env = vars
            .into_iter()
            .filter(|(k, _)| !k.starts_with(RESERVED_PREFIX))
            .collect();
        self
    }

    /// Sets where `${secret:NAME}` values come from. [`RunContext::new`]
    /// reads `SMELTD_SECRET_*` process variables only.
    #[must_use]
    pub fn with_secrets(mut self, secrets: Secrets) -> Self {
        self.secrets = secrets;
        self
    }

    /// Sets the project folder.
    #[must_use]
    pub fn with_project_dir(mut self, dir: impl Into<PathBuf>) -> Self {
        self.project_dir = Some(dir.into());
        self
    }

    /// Sets the folder of the file being run; relative file names in step
    /// configs (e.g. `run_pipeline`'s `pipeline`) start there.
    #[must_use]
    pub fn with_definition_dir(mut self, dir: impl Into<PathBuf>) -> Self {
        self.definition_dir = Some(dir.into());
        self
    }

    /// Sets the run-wide timeout given for this run (`None`: the
    /// definition's own `timeout:`, if any, applies).
    #[must_use]
    pub fn with_timeout(mut self, timeout: Option<Duration>) -> Self {
        self.timeout = timeout;
        self
    }

    /// The run-wide timeout given for this run, if any.
    pub fn timeout(&self) -> Option<Duration> {
        self.timeout
    }

    /// Where relative file names in step configs start: the folder of the
    /// file being run, else the project folder.
    pub fn base_dir(&self) -> Option<&Path> {
        self.definition_dir
            .as_deref()
            .or(self.project_dir.as_deref())
    }

    /// Where the file named `file` in a step config is: absolute names as
    /// given, relative ones from [`Self::base_dir`].
    ///
    /// # Errors
    /// A relative name when the run has no folder to start from.
    pub fn locate(&self, file: &str) -> Result<PathBuf, Diagnostic> {
        let path = Path::new(file);
        match self.base_dir() {
            _ if path.is_absolute() => Ok(path.to_path_buf()),
            Some(dir) => Ok(dir.join(path)),
            None => Err(Diagnostic::error(format!(
                "Can't tell where \"{file}\" is: this run didn't come from a file. Use an absolute path."
            ))
            .with_detail("relative file name without a base folder")),
        }
    }

    /// This context with `file` added to the definition files being run.
    #[must_use]
    pub(crate) fn running_file(mut self, file: PathBuf) -> Self {
        self.running.push(file);
        self
    }

    /// Whether `file` is already being run by a parent step in this run.
    pub(crate) fn is_running(&self, file: &Path) -> bool {
        self.running.iter().any(|f| f == file)
    }

    /// How many definitions run this one, directly or through others (0 for
    /// the file the run started with).
    pub(crate) fn depth(&self) -> usize {
        self.running.len()
    }

    /// Sets the start time (tests: makes `${today}` predictable).
    #[must_use]
    pub fn with_started(mut self, started: DateTime<FixedOffset>) -> Self {
        self.started = started;
        self
    }

    /// The value of built-in `name` for a run of `run_name`, or `None` when
    /// it isn't a built-in or has no value for this run (no project, no
    /// environment).
    fn builtin(&self, name: &str, run_name: &str) -> Option<Value> {
        let date = self.started.date_naive();
        let text = match name {
            "run.id" => self.run_id.clone(),
            "run.name" => run_name.to_owned(),
            "run.started" => self.started.to_rfc3339(),
            "today" => date.format("%Y-%m-%d").to_string(),
            "yesterday" => date.pred_opt()?.format("%Y-%m-%d").to_string(),
            "project.dir" => self.project_dir.as_ref()?.to_string_lossy().into_owned(),
            "env.name" => self.env_name.clone()?,
            _ => return None,
        };
        Some(Value::String(text))
    }

    /// The value given for `name` from outside the definition: value set
    /// during the run, then run value, environment file, process environment.
    fn given(&self, name: &str) -> Option<Value> {
        if let Some(v) = self.set_value(name) {
            return Some(v);
        }
        self.params
            .get(name)
            .or_else(|| self.env_vars.get(name))
            .cloned()
            .or_else(|| self.process_env.get(name).cloned().map(Value::String))
    }
}

/// Why a step can't set the variable `name`, if it can't. Shared by the
/// `set_variables` node and task.
///
/// # Errors
/// Not a plain name, a built-in, or a `SMELTD_*` name.
pub(crate) fn check_settable(name: &str) -> Result<(), Diagnostic> {
    if BUILTINS.contains(&name) {
        return Err(Diagnostic::error(format!(
            "\"{name}\" is set by smeltd itself and can't be changed."
        )));
    }
    if !is_identifier(name) {
        return Err(Diagnostic::error(format!(
            "\"{name}\" isn't a variable name. Use letters, digits and _, starting with a letter or _."
        )));
    }
    if name.starts_with(RESERVED_PREFIX) {
        return Err(Diagnostic::error(format!(
            "\"{name}\" starts with {}, which is kept for smeltd's own settings.",
            RESERVED_PREFIX
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    /// A context with a fixed start and nothing from the process.
    fn ctx() -> RunContext {
        let started = DateTime::parse_from_rfc3339("2026-03-01T08:30:00+07:00").expect("time");
        RunContext::new()
            .with_process_env([("P".to_owned(), "proc".to_owned())])
            .with_started(started)
    }

    /// Plain names can be set; built-ins, `SMELTD_*` and non-names can't.
    #[test]
    fn settable_names() {
        assert!(check_settable("_ok1").is_ok());
        let why = |n: &str| check_settable(n).expect_err(n).summary;
        assert!(why("today").contains("set by smeltd itself"));
        assert!(why("a-b").contains("isn't a variable name"));
        assert!(why("").contains("isn't a variable name"));
        assert!(why("SMELTD_X").contains("kept for smeltd"));
    }

    /// Files added along the way are found again and counted; others aren't.
    #[test]
    fn tracks_running_files() {
        let c = ctx().running_file("/a.yaml".into());
        assert!(c.is_running(Path::new("/a.yaml")));
        assert!(!c.is_running(Path::new("/b.yaml")));
        assert!(!ctx().is_running(Path::new("/a.yaml")));
        assert_eq!(ctx().depth(), 0);
        assert_eq!(c.running_file("/b.yaml".into()).depth(), 2);
    }

    /// Relative files start at the definition's folder, else the project's.
    #[test]
    fn base_dir_prefers_the_definition() {
        let c = ctx();
        assert_eq!(c.base_dir(), None);
        let c = c.with_project_dir("/p");
        assert_eq!(c.base_dir(), Some(std::path::Path::new("/p")));
        let c = c.with_definition_dir("/p/flows");
        assert_eq!(c.base_dir(), Some(std::path::Path::new("/p/flows")));
    }

    /// Absolute names are kept; relative ones need a base folder.
    #[test]
    fn locates_files() {
        let abs = std::env::temp_dir().join("p.yaml");
        let abs_s = abs.to_str().expect("utf-8");
        assert_eq!(ctx().locate(abs_s).expect("abs"), abs);
        let c = ctx().with_project_dir("/w");
        assert_eq!(c.locate("p.yaml").expect("rel"), Path::new("/w/p.yaml"));
        let d = ctx().locate("p.yaml").expect_err("no base");
        assert!(d.summary.contains("Can't tell where"));
    }

    /// Built-ins read the run; project and environment ones need a value.
    #[test]
    fn builtins() {
        let c = ctx();
        let b = |c: &RunContext, n| c.builtin(n, "demo");
        assert_eq!(b(&c, "today"), Some(json!("2026-03-01")));
        assert_eq!(b(&c, "yesterday"), Some(json!("2026-02-28")));
        assert_eq!(
            b(&c, "run.started"),
            Some(json!("2026-03-01T08:30:00+07:00"))
        );
        assert_eq!(b(&c, "run.name"), Some(json!("demo")));
        assert_eq!(b(&c, "run.id"), Some(json!(c.run_id)));
        assert_eq!(b(&c, "project.dir"), None);
        assert_eq!(b(&c, "env.name"), None);
        assert_eq!(b(&c, "nope"), None);
        let c = c.with_project_dir("/p").with_env("dev", BTreeMap::new());
        assert_eq!(b(&c, "project.dir"), Some(json!("/p")));
        assert_eq!(b(&c, "env.name"), Some(json!("dev")));
    }

    /// More params add to the given ones and win on the same name.
    #[test]
    fn more_params_add_and_override() {
        let c = ctx()
            .with_params([("A".to_owned(), json!(1)), ("B".to_owned(), json!(2))])
            .with_more_params([("B".to_owned(), json!(3)), ("C".to_owned(), json!(4))]);
        assert_eq!(c.given("A"), Some(json!(1)));
        assert_eq!(c.given("B"), Some(json!(3)));
        assert_eq!(c.given("C"), Some(json!(4)));
    }

    /// Run values beat the environment file, which beats the process.
    #[test]
    fn given_values_in_order() {
        let env = BTreeMap::from([("E".to_owned(), json!(1)), ("P".to_owned(), json!(2))]);
        let c = ctx()
            .with_env("dev", env)
            .with_params([("E".to_owned(), json!("run"))]);
        assert_eq!(c.given("E"), Some(json!("run")));
        assert_eq!(c.given("P"), Some(json!(2)));
        let c = ctx();
        assert_eq!(c.given("P"), Some(json!("proc")));
        assert_eq!(c.given("X"), None);
    }

    /// `SMELTD_*` process variables configure smeltd itself (and carry
    /// secrets), so `${...}` can't read them.
    #[test]
    fn ignores_smeltd_process_variables() {
        let c = RunContext::new().with_process_env([
            ("SMELTD_SECRET_DB".to_owned(), "pw".to_owned()),
            ("SMELTD_BIND".to_owned(), "x".to_owned()),
            ("HOME".to_owned(), "/h".to_owned()),
        ]);
        assert_eq!(c.given("SMELTD_SECRET_DB"), None);
        assert_eq!(c.given("SMELTD_BIND"), None);
        assert_eq!(c.given("HOME"), Some(json!("/h")));
    }

    /// Every run gets its own time-ordered id.
    #[test]
    fn run_ids_are_unique_v7() {
        let (a, b) = (RunContext::default(), RunContext::new());
        assert_ne!(a.run_id, b.run_id);
        let id = uuid::Uuid::parse_str(&a.run_id).expect("uuid");
        assert_eq!(id.get_version_num(), 7);
    }
}
