//! `javascript` workflow task: evaluates ES2023 JavaScript in sandboxed QuickJS
//! against the previous task's result (`records_count`, `files`), succeeding
//! when the function returns truthy (`true`) and failing otherwise.
//!
//! ```yaml
//! - id: check_result
//!   type: javascript
//!   script: |
//!     function evaluate(ctx) {
//!       return ctx.files.length > 0;
//!     }
//! ```

use std::time::Duration;

use schemars::JsonSchema;
use serde::Deserialize;
use serde_json::json;
use smeltd_core::{Diagnostic, KeyPath};

use super::file_mgmt::resolve_local;
use super::handed_on;
use crate::registry::{Category, TaskSpec};
use crate::script::{Language, Limits, Script};
use crate::workflow::{Task, TaskContext, TaskFuture};

/// `javascript` workflow task: evaluates a QuickJS predicate over the workflow result.
pub struct JavaScriptTask;

/// Config of [`JavaScriptTask`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct JavaScriptTaskConfig {
    /// Inline JavaScript source. Give either `script` or `file`, not both.
    #[serde(default)]
    pub script: Option<String>,
    /// Local `.js` script file. Give either `script` or `file`, not both.
    #[serde(default)]
    pub file: Option<String>,
    /// Function to call (`function(ctx) -> boolean`, default `"evaluate"`).
    #[serde(default = "default_fn")]
    pub function: String,
    /// Memory cap in MiB (default 256).
    #[serde(default)]
    pub memory_mb: Option<usize>,
    /// Time limit in milliseconds (default 30000).
    #[serde(default)]
    pub timeout_ms: Option<u64>,
}

/// Default entry function name.
fn default_fn() -> String {
    "evaluate".to_owned()
}

impl TaskSpec for JavaScriptTask {
    const TYPE: &'static str = "javascript";
    const CATEGORY: Category = Category::Scripting;
    const ICON: &'static str = "file-code";
    type Config = JavaScriptTaskConfig;
    const DESCRIPTION: &'static str =
        "Evaluates sandboxed JavaScript (QuickJS) against the previous task result.";
    const EXAMPLE: &'static str = r#"- id: check_result
  type: javascript
  script: |
    function evaluate(ctx) {
      return ctx.records_count >= 0;
    }
"#;

    /// Validates script source, function name, and limits.
    fn build(c: Self::Config) -> Result<Box<dyn Task>, Diagnostic> {
        let source = match (c.script, c.file) {
            (Some(_), Some(_)) => {
                return Err(Diagnostic::error("Give \"script\" or \"file\", not both.")
                    .at_path(KeyPath::root().key("file")));
            }
            (None, None) => {
                return Err(
                    Diagnostic::error("Give the code in \"script\" or a \"file\".")
                        .at_path(KeyPath::root().key("script")),
                );
            }
            (Some(s), None) if s.trim().is_empty() => {
                return Err(Diagnostic::error("\"script\" can't be empty.")
                    .at_path(KeyPath::root().key("script")));
            }
            (Some(s), None) => JsSource::Inline(s),
            (None, Some(f)) if f.trim().is_empty() => {
                return Err(Diagnostic::error("\"file\" can't be empty.")
                    .at_path(KeyPath::root().key("file")));
            }
            (None, Some(f)) => JsSource::File(f),
        };
        if c.function.trim().is_empty() {
            return Err(Diagnostic::error("\"function\" can't be empty.")
                .at_path(KeyPath::root().key("function")));
        }
        let defaults = Limits::default();
        let memory = match c.memory_mb {
            Some(0) => {
                return Err(Diagnostic::error("\"memory_mb\" must be at least 1.")
                    .at_path(KeyPath::root().key("memory_mb")));
            }
            Some(mb) => mb.saturating_mul(1 << 20),
            None => defaults.memory,
        };
        let time = match c.timeout_ms {
            Some(0) => {
                return Err(Diagnostic::error("\"timeout_ms\" must be at least 1.")
                    .at_path(KeyPath::root().key("timeout_ms")));
            }
            Some(ms) => Duration::from_millis(ms),
            None => defaults.time,
        };
        Ok(Box::new(JsTaskRunner {
            source,
            function: c.function,
            limits: Limits { memory, time },
        }))
    }
}

/// Script source.
#[derive(Clone)]
enum JsSource {
    /// Inline JS text.
    Inline(String),
    /// Local `.js` file path.
    File(String),
}

/// Runnable [`JavaScriptTask`].
struct JsTaskRunner {
    /// Inline or file source.
    source: JsSource,
    /// Function to invoke.
    function: String,
    /// QuickJS memory & time limits.
    limits: Limits,
}

impl Task for JsTaskRunner {
    /// Evaluates the JS function and succeeds iff it returns a truthy JSON value.
    fn run(&self, cx: TaskContext) -> TaskFuture {
        let source = self.source.clone();
        let function = self.function.clone();
        let limits = self.limits;

        Box::pin(async move {
            let code = match source {
                JsSource::Inline(s) => s,
                JsSource::File(f) => {
                    let p = resolve_local(&cx, &f, "file")?;
                    std::fs::read_to_string(&p).map_err(|e| {
                        Diagnostic::error(format!("Could not read script file \"{f}\"."))
                            .with_detail(e.to_string())
                    })?
                }
            };
            let mut script = Script::load(Language::JavaScript, &code, limits).await?;
            if !script.has(&function) {
                return Err(Diagnostic::error(format!(
                    "The script does not define a function named \"{function}\"."
                ))
                .at_path(KeyPath::root().key("function")));
            }
            let records_count: usize = cx.previous.records.iter().map(|b| b.num_rows()).sum();
            let files: Vec<String> = cx
                .previous
                .files
                .iter()
                .map(|p| p.display().to_string())
                .collect();
            let arg = json!({
                "records_count": records_count,
                "files": files,
            });
            let result = script.call(&function, &[arg]).await?;
            let truthy = match result {
                serde_json::Value::Bool(b) => b,
                serde_json::Value::Null => false,
                serde_json::Value::Number(n) => n.as_f64().is_some_and(|v| v != 0.0),
                serde_json::Value::String(s) => !s.is_empty(),
                _ => true,
            };
            if !truthy {
                return Err(Diagnostic::error("JavaScript evaluation returned false."));
            }
            Ok(handed_on(&cx))
        })
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::report::RunStatus;
    use crate::tasks::testing::{error, project, run};

    /// Config validation catches missing/both script & file and zero limits.
    #[test]
    fn checks_config() {
        assert_eq!(error::<JavaScriptTask>(json!({})).1, "script");
        assert_eq!(
            error::<JavaScriptTask>(
                json!({ "script": "function evaluate(){return true;}", "file": "a.js" })
            )
            .1,
            "file"
        );
        assert_eq!(
            error::<JavaScriptTask>(
                json!({ "script": "function evaluate(){return true;}", "timeout_ms": 0 })
            )
            .1,
            "timeout_ms"
        );
    }

    /// Succeeds when `evaluate` returns `true` and fails when it returns `false`.
    #[tokio::test]
    async fn evaluates_true_and_false() {
        let dir = project("js_task", &[]);
        let ok = run(
            &dir,
            "{ id: t, type: javascript, script: 'function evaluate(ctx) { return ctx.records_count === 0; }' }",
        )
        .await;
        assert_eq!(ok.status, RunStatus::Succeeded);

        let fail = run(
            &dir,
            "{ id: t, type: javascript, script: 'function evaluate(ctx) { return false; }' }",
        )
        .await;
        assert_eq!(fail.status, RunStatus::Failed);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
