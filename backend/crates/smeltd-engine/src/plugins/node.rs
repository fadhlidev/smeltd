//! `wasm_node`: runs a sandboxed WebAssembly Component Model or Core WASM
//! plugin over each incoming record in a pipeline.

use std::io::Cursor;
use std::path::PathBuf;
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_json::{LineDelimitedWriter, ReaderBuilder};
use schemars::JsonSchema;
use serde::Deserialize;
use serde_json::{Value, json};
use smeltd_core::Diagnostic;

use super::runtime::{LoadedPlugin, WasmSandboxLimits};
use crate::nodes::file_read::arrow_problem;
use crate::nodes::postgres::not_blank;
use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};

/// Node type marker for `wasm_node`.
pub struct WasmNode;

/// Config of [`WasmNode`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct WasmNodeConfig {
    /// Path to a `.wasm` or `.wat` plugin file (relative to the definition/project dir,
    /// or inside `.smeltd/plugins/`).
    pub wasm: String,
    /// Arbitrary JSON configuration object passed to the plugin's `transform` function.
    #[serde(default = "default_config")]
    pub config: Value,
    /// Optional instruction fuel limit per record (default `50_000_000`).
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

impl NodeSpec for WasmNode {
    const TYPE: &'static str = "wasm_node";
    const CATEGORY: Category = Category::Transform;
    const ICON: &'static str = "puzzle";
    type Config = WasmNodeConfig;
    const DESCRIPTION: &'static str = "Executes a sandboxed WebAssembly Component Model or Core WASM plugin for every incoming record.";
    const EXAMPLE: &'static str = r#"- id: custom_mask
  type: wasm_node
  wasm: plugins/mask_pii.wasm
  config: { fields: ["email"] }
"#;

    /// Validates config and builds the runnable `wasm_node`.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        not_blank("wasm", &config.wasm)?;
        Ok(Box::new(WasmTransformNode { cfg: config }))
    }
}

/// Runnable `wasm_node`.
struct WasmTransformNode {
    /// Validated configuration.
    cfg: WasmNodeConfig,
}

impl Node for WasmTransformNode {
    /// Loads the WASM binary once and invokes `transform` per incoming record.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let wasm_path = resolve_wasm_path(&self.cfg.wasm, io.env.run.base_dir());
            let plugin = LoadedPlugin::from_file(&wasm_path)
                .map_err(|e| Diagnostic::error("Could not load WASM plugin.").with_detail(e))?;

            let mut limits = WasmSandboxLimits::default();
            if let Some(f) = self.cfg.max_fuel {
                limits.max_fuel = f;
            }
            if let Some(mb) = self.cfg.max_memory_mb {
                limits.max_memory_bytes = mb.saturating_mul(1024 * 1024);
            }
            let config_json =
                serde_json::to_string(&self.cfg.config).unwrap_or_else(|_| "{}".to_string());

            while let Some(batch) = io.input.recv().await {
                if io.env.cancel.is_cancelled() {
                    break;
                }
                if batch.num_rows() == 0 {
                    continue;
                }

                // Serialize Arrow batch rows to NDJSON lines via arrow-json.
                let mut buf = Vec::new();
                {
                    let mut writer = LineDelimitedWriter::new(&mut buf);
                    writer.write(&batch).map_err(arrow_problem)?;
                    writer.finish().map_err(arrow_problem)?;
                }
                let text = String::from_utf8(buf).map_err(|e| {
                    Diagnostic::error("Invalid UTF-8 in JSON batch.").with_detail(e.to_string())
                })?;

                let mut out_lines = Vec::new();
                for line in text.lines() {
                    if line.trim().is_empty() {
                        continue;
                    }
                    let produced = plugin
                        .run_node_transform(line, &config_json, limits)
                        .map_err(|e| {
                            Diagnostic::error("WASM plugin execution failed.").with_detail(e)
                        })?;
                    for rec in produced {
                        if !rec.trim().is_empty() {
                            out_lines.push(rec);
                        }
                    }
                }

                if out_lines.is_empty() {
                    continue;
                }

                let out_batch = json_lines_to_batch(&out_lines)?;
                if !io.output.send(out_batch).await {
                    break;
                }
            }
            Ok(())
        })
    }
}

/// Resolves a plugin path against `base_dir` (and falls back to `.smeltd/plugins/<wasm>`).
pub(crate) fn resolve_wasm_path(raw: &str, base_dir: Option<&std::path::Path>) -> PathBuf {
    let p = PathBuf::from(raw);
    if p.is_absolute() {
        return p;
    }
    if let Some(base) = base_dir {
        let direct = base.join(&p);
        if direct.exists() {
            return direct;
        }
        let in_plugins = base.join(".smeltd/plugins").join(&p);
        if in_plugins.exists() {
            return in_plugins;
        }
        return direct;
    }
    p
}

/// Infers an Arrow schema from NDJSON lines and decodes them into a [`RecordBatch`].
fn json_lines_to_batch(lines: &[String]) -> Result<RecordBatch, Diagnostic> {
    let ndjson = lines.join("\n") + "\n";
    let (schema, _) = arrow_json::reader::infer_json_schema(Cursor::new(ndjson.as_bytes()), None)
        .map_err(arrow_problem)?;
    let mut reader = ReaderBuilder::new(Arc::new(schema))
        .build(Cursor::new(ndjson.as_bytes()))
        .map_err(arrow_problem)?;
    match reader.next() {
        Some(Ok(batch)) => Ok(batch),
        Some(Err(e)) => Err(arrow_problem(e)),
        None => Err(Diagnostic::error(
            "WASM plugin produced no readable records.",
        )),
    }
}
