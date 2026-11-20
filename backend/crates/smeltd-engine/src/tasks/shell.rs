//! `shell` task: runs a shell script or a program.
//!
//! ```yaml
//! - id: export
//!   type: shell
//!   script: |                # or `file: scripts/export.sh`
//!     ./export.sh "${day}" > out/${day}.csv
//!   shell: [bash, -e, -c]    # default [sh, -c]; with `file`, [sh]
//!   dir: work                # default: the workflow's folder
//!   env: { TOKEN: "${secret:TOKEN}" }
//!   timeout: 600             # seconds; default none
//! ```
//!
//! The script runs once per firing (per record with `for_each_record`)
//! as the last argument of `shell`; a `file` is passed by its path. The
//! process gets no input, the run's own environment plus `env`, and its
//! own process group (a job object on Windows): when the task times out
//! or the run is stopped, the whole group is killed, children included.
//!
//! The task fails when the process exits with a code other than 0; the
//! problem shows the code and the last lines it wrote to stderr. Output
//! lines go to the log at debug level. The previous result is handed on
//! unchanged.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use crate::registry::TaskSpec;
use crate::workflow::{Task, TaskContext, TaskFuture};

mod process;

/// Longest allowed `timeout`: a week.
const MAX_SECONDS: f64 = 7.0 * 24.0 * 3600.0;

/// `shell`: runs a script in a shell.
pub struct Shell;

/// Config of [`Shell`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ShellConfig {
    /// Script text. Give this or `file`.
    #[serde(default)]
    pub script: Option<String>,
    /// Script file, relative to the workflow's folder. Give this or
    /// `script`.
    #[serde(default)]
    pub file: Option<String>,
    /// Program and first arguments; the script (or the file's path) is
    /// added last. Default `[sh, -c]`, or `[sh]` with `file`.
    #[serde(default)]
    pub shell: Option<Vec<String>>,
    /// Working folder, relative to the workflow's folder.
    #[serde(default)]
    pub dir: Option<String>,
    /// Extra environment variables for the process.
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    /// Seconds after which the process is killed and the task fails.
    #[serde(default)]
    pub timeout: Option<f64>,
}

/// What the process runs, last on its command line.
#[derive(Debug)]
enum Script {
    /// Script text.
    Text(String),
    /// Script file, found at run time.
    File(String),
}

/// Runnable [`Shell`].
#[derive(Debug)]
struct Running {
    /// Program and first arguments.
    shell: Vec<String>,
    /// Last argument.
    script: Script,
    /// Working folder as written.
    dir: Option<String>,
    /// Extra environment.
    env: BTreeMap<String, String>,
    /// Kill after this long.
    timeout: Option<Duration>,
}

impl TaskSpec for Shell {
    const TYPE: &'static str = "shell";
    type Config = ShellConfig;
    const DESCRIPTION: &'static str = "Runs a shell script or a program.";
    const EXAMPLE: &'static str = r#"- id: export
  type: shell
  script: |                # or `file: scripts/export.sh`
    ./export.sh "${day}" > out/${day}.csv
  shell: [bash, -e, -c]    # default [sh, -c]; with `file`, [sh]
  dir: work                # default: the workflow's folder
  env: { TOKEN: "${secret:TOKEN}" }
  timeout: 600             # seconds; default none
"#;

    /// Checks that exactly one of `script` and `file` is given, `shell`
    /// names a program, `env` names are usable and `timeout` is in range.
    fn build(c: ShellConfig) -> Result<Box<dyn Task>, Diagnostic> {
        let at = |key: &str| KeyPath::root().key(key);
        let script = match (c.script, c.file) {
            (Some(_), Some(_)) => {
                return Err(
                    Diagnostic::error("Give \"script\" or \"file\", not both.").at_path(at("file"))
                );
            }
            (None, None) => {
                return Err(Diagnostic::error(
                    "Give the script to run in \"script\" or a \"file\".",
                )
                .at_path(at("script")));
            }
            (Some(s), None) if s.trim().is_empty() => {
                return Err(Diagnostic::error("\"script\" can't be empty.").at_path(at("script")));
            }
            (None, Some(f)) if f.trim().is_empty() => {
                return Err(Diagnostic::error("\"file\" can't be empty.").at_path(at("file")));
            }
            (Some(s), None) => Script::Text(s),
            (None, Some(f)) => Script::File(f),
        };
        let shell = c.shell.unwrap_or_else(|| match script {
            Script::Text(_) => vec!["sh".into(), "-c".into()],
            Script::File(_) => vec!["sh".into()],
        });
        if shell.first().is_none_or(|p| p.trim().is_empty()) {
            return Err(Diagnostic::error("\"shell\" needs a program to run.").at_path(at("shell")));
        }
        if let Some(name) = c
            .env
            .keys()
            .find(|k| k.is_empty() || k.contains(['=', '\0']))
        {
            return Err(Diagnostic::error(format!(
                "\"{name}\" can't be an environment variable name."
            ))
            .at_path(at("env")));
        }
        let timeout = match c.timeout {
            None => None,
            Some(s) if s > 0.0 && s <= MAX_SECONDS => Some(Duration::from_secs_f64(s)),
            Some(s) => {
                return Err(Diagnostic::error(format!(
                    "Time out after more than 0 and up to {MAX_SECONDS} seconds (a week), not {s}."
                ))
                .at_path(at("timeout")));
            }
        };
        Ok(Box::new(Arc::new(Running {
            shell,
            script,
            dir: c.dir,
            env: c.env,
            timeout,
        })))
    }
}

impl Task for Arc<Running> {
    /// Starts the process and waits for it, killing its group on timeout
    /// or when the run is stopped (the future is dropped).
    fn run(&self, cx: TaskContext) -> TaskFuture {
        let me = Arc::clone(self);
        Box::pin(async move {
            let last = match &me.script {
                Script::Text(s) => s.clone().into(),
                Script::File(f) => {
                    let path = cx.vars.locate(f)?;
                    if !path.is_file() {
                        return Err(Diagnostic::error(format!(
                            "The script file \"{f}\" doesn't exist."
                        ))
                        .with_detail(path.display().to_string()));
                    }
                    path.into_os_string()
                }
            };
            let dir = match &me.dir {
                Some(d) => Some(cx.vars.locate(d)?),
                None => cx.run.base_dir().map(PathBuf::from),
            };
            let run = process::Run {
                program: &me.shell[0],
                args: me.shell[1..].iter().map(Into::into).chain([last]).collect(),
                dir,
                env: &me.env,
                timeout: me.timeout,
            };
            run.go().await?;
            Ok(super::handed_on(&cx))
        })
    }
}

#[cfg(test)]
mod tests;
