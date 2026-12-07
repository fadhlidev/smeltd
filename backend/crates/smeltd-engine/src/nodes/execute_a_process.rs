//! `execute_a_process`: runs an OS command from `process_field` for each
//! incoming record and appends `result_field` (stdout), `error_field` (stderr),
//! and `exit_value_field` (exit code).
//!
//! ```yaml
//! - id: run_cmd
//!   type: execute_a_process
//!   process_field: cmd
//!   result_field: stdout
//! ```

use std::sync::Arc;

use arrow_array::builder::{Int64Builder, StringBuilder};
use arrow_array::{ArrayRef, RecordBatch};
use arrow_cast::display::array_value_to_string;
use arrow_schema::{DataType, Field, Schema};
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};
use tokio::process::Command;

use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};

/// Node type marker.
pub struct ExecuteAProcess;

/// Config of [`ExecuteAProcess`].
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ExecuteAProcessConfig {
    /// Input column containing the shell command to execute.
    pub process_field: String,
    /// Output column for stdout (default `"result"`).
    #[serde(default = "default_result_field")]
    pub result_field: String,
    /// Output column for stderr (default `"error_output"`).
    #[serde(default = "default_error_field")]
    pub error_field: String,
    /// Output column for the process exit code (default `"exit_value"`).
    #[serde(default = "default_exit_value_field")]
    pub exit_value_field: String,
    /// Fail the node if a command exits with a non-zero status (default `false`).
    #[serde(default)]
    pub fail_if_not_success: bool,
}

/// Default `result_field`.
fn default_result_field() -> String {
    "result".to_string()
}

/// Default `error_field`.
fn default_error_field() -> String {
    "error_output".to_string()
}

/// Default `exit_value_field`.
fn default_exit_value_field() -> String {
    "exit_value".to_string()
}

impl NodeSpec for ExecuteAProcess {
    const TYPE: &'static str = "execute_a_process";
    const CATEGORY: Category = Category::Utility;
    const ICON: &'static str = "terminal";
    type Config = ExecuteAProcessConfig;
    const DESCRIPTION: &'static str = "Executes an OS shell command per incoming record and captures stdout, stderr, and exit code.";
    const EXAMPLE: &'static str = r#"- id: run_cmd
  type: execute_a_process
  process_field: cmd
  result_field: stdout
"#;

    /// Validates non-blank `process_field`.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        if config.process_field.trim().is_empty() {
            return Err(Diagnostic::error("`process_field` must not be blank.")
                .at_path(KeyPath::root().key("process_field")));
        }
        Ok(Box::new(Runner { config }))
    }
}

/// Runnable `execute_a_process` node.
struct Runner {
    /// Validated config.
    config: ExecuteAProcessConfig,
}

impl Node for Runner {
    /// Runs each row's shell command via `sh -c` (or `cmd /C` on Windows).
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            while let Some(batch) = io.input.recv().await {
                if io.env.cancel.is_cancelled() {
                    break;
                }
                let schema = batch.schema();
                let idx = schema.index_of(&self.config.process_field).map_err(|_| {
                    Diagnostic::error(format!(
                        "Column \"{}\" not found in input.",
                        self.config.process_field
                    ))
                })?;
                let col = batch.column(idx);

                let mut out_b = StringBuilder::new();
                let mut err_b = StringBuilder::new();
                let mut code_b = Int64Builder::with_capacity(batch.num_rows());

                for row in 0..batch.num_rows() {
                    if io.env.cancel.is_cancelled() {
                        return Ok(());
                    }
                    if col.is_null(row) {
                        out_b.append_null();
                        err_b.append_null();
                        code_b.append_null();
                        continue;
                    }
                    let cmd_str = array_value_to_string(col, row).unwrap_or_default();
                    let mut cmd = if cfg!(windows) {
                        let mut c = Command::new("cmd");
                        c.args(["/C", &cmd_str]);
                        c
                    } else {
                        let mut c = Command::new("sh");
                        c.args(["-c", &cmd_str]);
                        c
                    };
                    let output = cmd.output().await.map_err(|e| {
                        Diagnostic::error(format!("Failed spawning command \"{cmd_str}\": {e}"))
                    })?;
                    let exit = i64::from(output.status.code().unwrap_or(-1));
                    let stdout = String::from_utf8_lossy(&output.stdout)
                        .trim_end()
                        .to_string();
                    let stderr = String::from_utf8_lossy(&output.stderr)
                        .trim_end()
                        .to_string();
                    if self.config.fail_if_not_success && exit != 0 {
                        return Err(Diagnostic::error(format!(
                            "Command \"{cmd_str}\" exited with status {exit}: {stderr}"
                        )));
                    }
                    out_b.append_value(stdout);
                    err_b.append_value(stderr);
                    code_b.append_value(exit);
                }

                let mut fields: Vec<Arc<Field>> = schema.fields().iter().cloned().collect();
                fields.push(Arc::new(Field::new(
                    &self.config.result_field,
                    DataType::Utf8,
                    true,
                )));
                fields.push(Arc::new(Field::new(
                    &self.config.error_field,
                    DataType::Utf8,
                    true,
                )));
                fields.push(Arc::new(Field::new(
                    &self.config.exit_value_field,
                    DataType::Int64,
                    true,
                )));
                let mut cols = batch.columns().to_vec();
                cols.push(Arc::new(out_b.finish()) as ArrayRef);
                cols.push(Arc::new(err_b.finish()) as ArrayRef);
                cols.push(Arc::new(code_b.finish()) as ArrayRef);
                let out =
                    RecordBatch::try_new(Arc::new(Schema::new(fields)), cols).map_err(|e| {
                        Diagnostic::error("Failed to build execute_a_process batch.")
                            .with_detail(e.to_string())
                    })?;
                if !io.output.send(out).await {
                    break;
                }
            }
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use arrow_array::{Int64Array, StringArray};
    use serde_json::json;

    use super::*;
    use crate::nodes::testing::{collect, config};

    #[tokio::test]
    async fn executes_shell_command_and_captures_output() {
        let schema = Arc::new(Schema::new(vec![Field::new("cmd", DataType::Utf8, false)]));
        let batch = RecordBatch::try_new(
            schema,
            vec![Arc::new(StringArray::from(vec!["echo smeltd-ok"]))],
        )
        .expect("batch");

        let cfg: ExecuteAProcessConfig = config(json!({
            "process_field": "cmd",
            "result_field": "stdout"
        }));
        let out = collect(ExecuteAProcess::build(cfg).expect("build"), vec![batch])
            .await
            .expect("run");
        let stdout = out[0]
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("str");
        let exit = out[0]
            .column(3)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("i64");
        assert_eq!(stdout.value(0), "smeltd-ok");
        assert_eq!(exit.value(0), 0);
    }
}
