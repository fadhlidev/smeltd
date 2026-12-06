//! Plugin manifest (`plugin.yaml`) schema describing a WASM node or task plugin.

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Whether a WASM plugin implements a pipeline node or a workflow task.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PluginKind {
    /// Custom pipeline node (`wasm_node` / `smeltd-node` WIT world).
    Node,
    /// Custom workflow task (`wasm_task` / `smeltd-task` WIT world).
    Task,
}

/// Metadata describing an installable Smeltd WASM plugin.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PluginManifest {
    /// Unique lowercase plugin identifier (e.g. `acme-mask-pii`).
    pub id: String,
    /// Human-readable display name.
    pub name: String,
    /// Semantic version string (e.g. `1.0.0`).
    pub version: String,
    /// Whether this plugin provides a `node` or a `task`.
    pub kind: PluginKind,
    /// Relative filename of the `.wasm` component or module.
    pub wasm: String,
    /// Short one-line description shown in Studio.
    #[serde(default)]
    pub description: String,
    /// Optional hex-encoded SHA-256 checksum of the `.wasm` binary.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sha256: Option<String>,
    /// Optional JSON Schema describing the plugin's `config` object.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub config_schema: Option<Value>,
}
