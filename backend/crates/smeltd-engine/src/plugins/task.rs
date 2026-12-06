//! `wasm_task`: runs a sandboxed WebAssembly Component Model or Core WASM
//! plugin as a custom workflow task.

use schemars::JsonSchema;
use serde::Deserialize;
use serde_json::{Value, json};
use smeltd_core::Diagnostic;

use super::node::resolve_wasm_path;
use super::runtime::{LoadedPlugin, WasmSandboxLimits};
use crate::nodes::postgres::not_blank;
use crate::registry::{Category, TaskSpec};
use crate::workflow::{Task, TaskContext, TaskFuture};

/// Task type marker for `wasm_task`.
pub struct WasmTask;

/// Config of [`WasmTask`].
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct WasmTaskConfig {
    /// Path to a `.wasm` or `.wat` plugin file.
    pub wasm: String,
    /// Arbitrary JSON configuration object passed to the plugin's `execute` function.
    #[serde(default = "default_config")]
    pub config: Value,
    /// Optional instruction fuel limit (default `50_000_000`).
    #[serde(default)]
    pub max_fuel: Option<u64>,
    /// Optional linear memory cap in MiB (default `64`).
    #[serde(default)]
    pub max_memory_mb: Option<usize>,
}

/// Default empty JSON object config.
fn default_config() -> Value {
    json!({})
}

impl TaskSpec for WasmTask {
    const TYPE: &'static str = "wasm_task";
    const CATEGORY: Category = Category::Scripting;
    const ICON: &'static str = "puzzle";
    type Config = WasmTaskConfig;
    const DESCRIPTION: &'static str =
        "Executes a sandboxed WebAssembly Component Model or Core WASM plugin as a workflow task.";
    const EXAMPLE: &'static str = r#"- id: verify_export
  type: wasm_task
  wasm: plugins/verify.wasm
  config: { min_rows: 1 }
"#;

    /// Validates config and builds the runnable `wasm_task`.
    fn build(config: Self::Config) -> Result<Box<dyn Task>, Diagnostic> {
        not_blank("wasm", &config.wasm)?;
        Ok(Box::new(WasmWorkflowTask { cfg: config }))
    }
}

/// Runnable `wasm_task`.
struct WasmWorkflowTask {
    /// Validated configuration.
    cfg: WasmTaskConfig,
}

impl Task for WasmWorkflowTask {
    /// Loads and runs the WASM task plugin with the workflow's context.
    fn run(&self, ctx: TaskContext) -> TaskFuture {
        let cfg = self.cfg.clone();
        Box::pin(async move {
            let wasm_path = resolve_wasm_path(&cfg.wasm, ctx.run.base_dir());
            let plugin = LoadedPlugin::from_file(&wasm_path).map_err(|e| {
                Diagnostic::error("Could not load WASM task plugin.").with_detail(e)
            })?;

            let mut limits = WasmSandboxLimits::default();
            if let Some(f) = cfg.max_fuel {
                limits.max_fuel = f;
            }
            if let Some(mb) = cfg.max_memory_mb {
                limits.max_memory_bytes = mb.saturating_mul(1024 * 1024);
            }

            let config_json =
                serde_json::to_string(&cfg.config).unwrap_or_else(|_| "{}".to_string());
            let context_json = json!({
                "records_count": ctx.previous.records.iter().map(arrow_array::RecordBatch::num_rows).sum::<usize>(),
                "files": ctx.previous.files,
            })
            .to_string();

            let _output = plugin
                .run_task_execute(&config_json, &context_json, limits)
                .map_err(|e| Diagnostic::error("WASM task plugin failed.").with_detail(e))?;

            Ok(Default::default())
        })
    }
}
