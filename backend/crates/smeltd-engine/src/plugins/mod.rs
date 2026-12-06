//! WebAssembly Plugin SDK (Component Model + Core WASM via `wasmtime`).
//!
//! Enables custom pipeline nodes (`wasm_node`) and custom workflow tasks
//! (`wasm_task`) authored in Rust, Go, JavaScript, or Python and executed
//! inside a fuel- and memory-bounded `wasmtime` sandbox.

pub mod manifest;
pub mod node;
pub mod runtime;
pub mod task;
#[cfg(test)]
mod tests;

pub use manifest::{PluginKind, PluginManifest};
pub use node::{WasmNode, WasmNodeConfig};
pub use runtime::{DEFAULT_MAX_FUEL, DEFAULT_MAX_MEMORY_BYTES, LoadedPlugin, WasmSandboxLimits};
pub use task::{WasmTask, WasmTaskConfig};
