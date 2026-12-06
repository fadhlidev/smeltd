//! Sandboxed `wasmtime` runtime supporting both WebAssembly Component Model
//! plugins (WIT `smeltd:plugin@0.1.0`) and core WASM modules with fuel and
//! memory limits.

use std::path::Path;

use wasmtime::component::{Component, Linker};
use wasmtime::{Config, Engine, Instance, Module, Store, StoreLimits, StoreLimitsBuilder};

/// WIT Component Model bindings for `world smeltd-node`.
#[allow(missing_docs, clippy::missing_docs_in_private_items)]
mod node_bindings {
    wasmtime::component::bindgen!({
        world: "smeltd-node",
        path: "wit/smeltd-plugin.wit",
    });
}

/// WIT Component Model bindings for `world smeltd-task`.
#[allow(missing_docs, clippy::missing_docs_in_private_items)]
mod task_bindings {
    wasmtime::component::bindgen!({
        world: "smeltd-task",
        path: "wit/smeltd-plugin.wit",
    });
}

/// Default instruction fuel budget per plugin invocation (~50M WASM ops).
pub const DEFAULT_MAX_FUEL: u64 = 50_000_000;
/// Default linear memory cap per plugin instance (64 MiB).
pub const DEFAULT_MAX_MEMORY_BYTES: usize = 64 * 1024 * 1024;

/// Resource limits enforced on every WASM plugin execution.
#[derive(Debug, Clone, Copy)]
pub struct WasmSandboxLimits {
    /// Maximum instruction fuel per invocation; traps if exceeded (prevents infinite loops).
    pub max_fuel: u64,
    /// Maximum linear memory size in bytes.
    pub max_memory_bytes: usize,
}

impl Default for WasmSandboxLimits {
    /// Returns [`DEFAULT_MAX_FUEL`] and [`DEFAULT_MAX_MEMORY_BYTES`].
    fn default() -> Self {
        Self {
            max_fuel: DEFAULT_MAX_FUEL,
            max_memory_bytes: DEFAULT_MAX_MEMORY_BYTES,
        }
    }
}

/// Per-store state holding resource limits.
struct HostState {
    /// Memory and table growth limits.
    limits: StoreLimits,
}

/// Compiled WASM plugin binary (either a Component Model component or a core module).
pub enum LoadedPlugin {
    /// WebAssembly Component Model binary implementing `wit/smeltd-plugin.wit`.
    Component {
        /// Shared engine configured with fuel and component model enabled.
        engine: Engine,
        /// Pre-compiled component.
        component: Component,
    },
    /// Core WebAssembly module exporting `memory`, `alloc`, and `transform` / `execute`.
    CoreModule {
        /// Shared engine configured with fuel enabled.
        engine: Engine,
        /// Pre-compiled core module.
        module: Module,
    },
}

impl LoadedPlugin {
    /// Loads and compiles a `.wasm` or `.wat` file from disk.
    ///
    /// # Errors
    /// Returns a descriptive error string if the file cannot be read or compiled.
    pub fn from_file(path: &Path) -> Result<Self, String> {
        let bytes = std::fs::read(path)
            .map_err(|e| format!("failed to read WASM plugin `{}`: {e}", path.display()))?;
        Self::from_bytes(&bytes)
    }

    /// Compiles raw WASM binary or WAT text bytes, automatically selecting
    /// Component Model or Core Module execution.
    ///
    /// # Errors
    /// Returns a descriptive error string if compilation fails.
    pub fn from_bytes(bytes: &[u8]) -> Result<Self, String> {
        let mut cfg = Config::new();
        cfg.consume_fuel(true);
        cfg.wasm_component_model(true);
        let engine = Engine::new(&cfg).map_err(|e| format!("wasmtime engine error: {e}"))?;

        if is_component_binary(bytes) {
            let component = Component::new(&engine, bytes)
                .map_err(|e| format!("failed to compile WASM component: {e}"))?;
            Ok(Self::Component { engine, component })
        } else {
            // Try Component first only if WAT text starts with `(component`; otherwise core Module.
            let trimmed = bytes
                .iter()
                .position(|b| !b.is_ascii_whitespace())
                .map(|idx| &bytes[idx..])
                .unwrap_or(&[]);
            if trimmed.starts_with(b"(component") {
                let component = Component::new(&engine, bytes)
                    .map_err(|e| format!("failed to compile WAT component: {e}"))?;
                Ok(Self::Component { engine, component })
            } else {
                let module = Module::new(&engine, bytes)
                    .map_err(|e| format!("failed to compile WASM module: {e}"))?;
                Ok(Self::CoreModule { engine, module })
            }
        }
    }

    /// Executes the plugin's node `transform(record_json, config_json)` entry point.
    ///
    /// # Errors
    /// Returns an error if the plugin traps, exceeds fuel/memory limits, or returns `Err`.
    pub fn run_node_transform(
        &self,
        record_json: &str,
        config_json: &str,
        limits: WasmSandboxLimits,
    ) -> Result<Vec<String>, String> {
        match self {
            Self::Component { engine, component } => {
                let mut store = make_store(engine, limits)?;
                let linker = Linker::new(engine);
                let bindings =
                    node_bindings::SmeltdNode::instantiate(&mut store, component, &linker)
                        .map_err(|e| format!("WASM component instantiation failed: {e}"))?;
                bindings
                    .smeltd_plugin_node_plugin()
                    .call_transform(&mut store, record_json, config_json)
                    .map_err(|e| format!("WASM node trap: {e}"))?
            }
            Self::CoreModule { engine, module } => {
                let out_json = call_core_abi(
                    engine,
                    module,
                    "transform",
                    record_json,
                    config_json,
                    limits,
                )?;
                // Core ABI returns either a JSON array of record objects or a single JSON object.
                let val: serde_json::Value = serde_json::from_str(&out_json)
                    .map_err(|e| format!("WASM node returned invalid JSON: {e}"))?;
                match val {
                    serde_json::Value::Array(items) => Ok(items
                        .into_iter()
                        .map(|v| serde_json::to_string(&v).unwrap_or_default())
                        .collect()),
                    serde_json::Value::Null => Ok(Vec::new()),
                    other => Ok(vec![serde_json::to_string(&other).unwrap_or_default()]),
                }
            }
        }
    }

    /// Executes the plugin's workflow task `execute(config_json, context_json)` entry point.
    ///
    /// # Errors
    /// Returns an error if the plugin traps, exceeds fuel/memory limits, or returns `Err`.
    pub fn run_task_execute(
        &self,
        config_json: &str,
        context_json: &str,
        limits: WasmSandboxLimits,
    ) -> Result<String, String> {
        match self {
            Self::Component { engine, component } => {
                let mut store = make_store(engine, limits)?;
                let linker = Linker::new(engine);
                let bindings =
                    task_bindings::SmeltdTask::instantiate(&mut store, component, &linker)
                        .map_err(|e| format!("WASM component instantiation failed: {e}"))?;
                bindings
                    .smeltd_plugin_task_plugin()
                    .call_execute(&mut store, config_json, context_json)
                    .map_err(|e| format!("WASM task trap: {e}"))?
            }
            Self::CoreModule { engine, module } => {
                call_core_abi(engine, module, "execute", config_json, context_json, limits)
            }
        }
    }
}

/// Returns `true` when `bytes` begins with the binary WebAssembly Component header
/// (`\0asm` magic + layer `0x0d 0x00 0x01 0x00`).
fn is_component_binary(bytes: &[u8]) -> bool {
    bytes.len() >= 8
        && bytes[0..4] == [0x00, b'a', b's', b'm']
        && bytes[4..8] == [0x0d, 0x00, 0x01, 0x00]
}

/// Creates a sandboxed [`Store`] with fuel and memory limits configured.
fn make_store(engine: &Engine, limits: WasmSandboxLimits) -> Result<Store<HostState>, String> {
    let store_limits = StoreLimitsBuilder::new()
        .memory_size(limits.max_memory_bytes)
        .build();
    let mut store = Store::new(
        engine,
        HostState {
            limits: store_limits,
        },
    );
    store.limiter(|s| &mut s.limits);
    store
        .set_fuel(limits.max_fuel)
        .map_err(|e| format!("failed to set WASM fuel limit: {e}"))?;
    Ok(store)
}

/// Invokes a core WASM module exporting `memory`, `alloc(len: i32) -> i32`, and
/// `<func_name>(a_ptr: i32, a_len: i32, b_ptr: i32, b_len: i32) -> i64`
/// returning packed `(out_ptr << 32) | out_len` (or negative error code).
fn call_core_abi(
    engine: &Engine,
    module: &Module,
    func_name: &str,
    arg_a: &str,
    arg_b: &str,
    limits: WasmSandboxLimits,
) -> Result<String, String> {
    let mut store = make_store(engine, limits)?;
    let instance = Instance::new(&mut store, module, &[])
        .map_err(|e| format!("WASM core instantiation failed: {e}"))?;

    let memory = instance
        .get_memory(&mut store, "memory")
        .ok_or_else(|| "WASM module must export `memory`".to_string())?;
    let alloc = instance
        .get_typed_func::<i32, i32>(&mut store, "alloc")
        .map_err(|e| format!("WASM module must export `alloc(i32) -> i32`: {e}"))?;
    let entry = instance
        .get_typed_func::<(i32, i32, i32, i32), i64>(&mut store, func_name)
        .map_err(|e| {
            format!("WASM module must export `{func_name}(i32, i32, i32, i32) -> i64`: {e}")
        })?;

    let a_bytes = arg_a.as_bytes();
    let b_bytes = arg_b.as_bytes();
    let a_len = i32::try_from(a_bytes.len()).map_err(|_| "input too large".to_string())?;
    let b_len = i32::try_from(b_bytes.len()).map_err(|_| "config too large".to_string())?;

    let a_ptr = alloc
        .call(&mut store, a_len)
        .map_err(|e| format!("WASM alloc failed: {e}"))?;
    memory
        .write(&mut store, a_ptr as usize, a_bytes)
        .map_err(|e| format!("WASM memory write failed: {e}"))?;

    let b_ptr = alloc
        .call(&mut store, b_len)
        .map_err(|e| format!("WASM alloc failed: {e}"))?;
    memory
        .write(&mut store, b_ptr as usize, b_bytes)
        .map_err(|e| format!("WASM memory write failed: {e}"))?;

    let packed = entry
        .call(&mut store, (a_ptr, a_len, b_ptr, b_len))
        .map_err(|e| format!("WASM `{func_name}` trap: {e}"))?;
    if packed < 0 {
        return Err(format!("WASM `{func_name}` returned error code {packed}"));
    }

    let out_ptr = ((packed as u64) >> 32) as usize;
    let out_len = ((packed as u64) & 0xffff_ffff) as usize;
    let mut out_buf = vec![0u8; out_len];
    memory
        .read(&store, out_ptr, &mut out_buf)
        .map_err(|e| format!("WASM memory read failed: {e}"))?;
    String::from_utf8(out_buf).map_err(|e| format!("WASM output is not valid UTF-8: {e}"))
}
