//! Persistent local plugin store (`.smeltd/plugins/`) with SHA-256 verification
//! and `wasmtime` compile-time validation on install.

use std::path::{Path, PathBuf};
use std::sync::{Mutex, PoisonError};

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use smeltd_engine::plugins::{LoadedPlugin, PluginKind};
use utoipa::ToSchema;

/// One installed WASM plugin tracked in `.smeltd/plugins/registry.json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct InstalledPlugin {
    /// Unique lowercase plugin identifier.
    pub id: String,
    /// Human-readable display name.
    pub name: String,
    /// Semantic version string.
    pub version: String,
    /// `"node"` or `"task"`.
    pub kind: String,
    /// Short one-line description.
    pub description: String,
    /// Relative `.wasm` filename inside `.smeltd/plugins/`.
    pub wasm_file: String,
    /// Hex-encoded SHA-256 digest of the installed WASM binary.
    pub sha256: String,
    /// Whether this plugin is enabled for execution.
    pub enabled: bool,
    /// RFC 3339 UTC timestamp when installed or upgraded.
    pub installed_at: String,
}

/// One entry in the plugin registry catalog (`GET /api/v1/plugins/catalog`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct CatalogPlugin {
    /// Unique plugin identifier.
    pub id: String,
    /// Display name.
    pub name: String,
    /// Latest available version.
    pub version: String,
    /// `"node"` or `"task"`.
    pub kind: String,
    /// Short summary.
    pub description: String,
    /// Download or documentation URL.
    pub url: String,
}

/// Request body for `POST /api/v1/plugins/install`.
#[derive(Debug, Clone, Deserialize, ToSchema)]
pub struct InstallPluginRequest {
    /// Unique lowercase plugin identifier (`[a-z0-9][a-z0-9-_]*`).
    pub id: String,
    /// Display name.
    pub name: String,
    /// Semantic version string (e.g. `1.0.0`).
    pub version: String,
    /// `"node"` or `"task"`.
    pub kind: String,
    /// Optional one-line description.
    #[serde(default)]
    pub description: String,
    /// Base64-encoded `.wasm` component/module (or WAT source) bytes.
    pub wasm_base64: String,
    /// Optional expected hex SHA-256 checksum; install fails on mismatch.
    #[serde(default)]
    pub sha256: Option<String>,
}

/// Request body for `PATCH /api/v1/plugins/{id}`.
#[derive(Debug, Clone, Deserialize, ToSchema)]
pub struct TogglePluginRequest {
    /// Target enabled state.
    pub enabled: bool,
}

/// Errors returned by [`PluginStore`].
#[derive(Debug, thiserror::Error)]
pub enum PluginError {
    /// Invalid request payload, checksum mismatch, or invalid WASM binary.
    #[error("{0}")]
    Invalid(String),
    /// Plugin ID not found.
    #[error("plugin `{0}` not found")]
    NotFound(String),
    /// Filesystem persistence error.
    #[error("plugin store error: {0}")]
    Io(String),
}

/// Thread-safe store managing installed WASM plugins under `<project>/.smeltd/plugins/`.
pub struct PluginStore {
    /// Directory containing `registry.json` and `<id>.wasm` binaries.
    dir: PathBuf,
    /// Path to `registry.json`.
    index_path: PathBuf,
    /// Serializes read/modify/write cycles.
    lock: Mutex<()>,
}

impl PluginStore {
    /// Opens a [`PluginStore`] under `<project_dir>/.smeltd/plugins/`.
    pub fn for_project(project_dir: &Path) -> Self {
        let dir = project_dir.join(".smeltd/plugins");
        Self {
            index_path: dir.join("registry.json"),
            dir,
            lock: Mutex::new(()),
        }
    }

    /// Lists all installed plugins sorted by `id`.
    ///
    /// # Errors
    /// Returns [`PluginError::Io`] if `registry.json` cannot be read.
    pub fn list(&self) -> Result<Vec<InstalledPlugin>, PluginError> {
        let _g = self.lock.lock().unwrap_or_else(PoisonError::into_inner);
        let mut items = self.load_unlocked()?;
        items.sort_by(|a, b| a.id.cmp(&b.id));
        Ok(items)
    }

    /// Validates, compiles, checksum-verifies, and installs (or upgrades) a plugin.
    ///
    /// # Errors
    /// Returns [`PluginError::Invalid`] if the ID, kind, base64, SHA-256, or WASM is invalid.
    pub fn install(&self, req: InstallPluginRequest) -> Result<InstalledPlugin, PluginError> {
        validate_plugin_id(&req.id)?;
        if req.name.trim().is_empty() {
            return Err(PluginError::Invalid(
                "plugin `name` must not be blank".to_string(),
            ));
        }
        if req.version.trim().is_empty() {
            return Err(PluginError::Invalid(
                "plugin `version` must not be blank".to_string(),
            ));
        }
        let kind_parsed: PluginKind = match req.kind.as_str() {
            "node" => PluginKind::Node,
            "task" => PluginKind::Task,
            other => {
                return Err(PluginError::Invalid(format!(
                    "plugin `kind` must be `node` or `task`, got `{other}`"
                )));
            }
        };
        let _ = kind_parsed;

        let bytes = STANDARD
            .decode(req.wasm_base64.trim())
            .map_err(|e| PluginError::Invalid(format!("invalid base64 in `wasm_base64`: {e}")))?;
        if bytes.is_empty() {
            return Err(PluginError::Invalid(
                "WASM payload must not be empty".to_string(),
            ));
        }

        // Verify SHA-256 checksum if caller supplied one.
        let digest: String = Sha256::digest(&bytes)
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect();
        if let Some(expected) = &req.sha256
            && !expected.eq_ignore_ascii_case(&digest)
        {
            return Err(PluginError::Invalid(format!(
                "SHA-256 mismatch: expected `{expected}`, got `{digest}`"
            )));
        }

        // Compile-validate with wasmtime before persisting to disk.
        LoadedPlugin::from_bytes(&bytes)
            .map_err(|e| PluginError::Invalid(format!("WASM validation failed: {e}")))?;

        let _g = self.lock.lock().unwrap_or_else(PoisonError::into_inner);
        std::fs::create_dir_all(&self.dir)
            .map_err(|e| PluginError::Io(format!("create plugins dir: {e}")))?;

        let wasm_file = format!("{}.wasm", req.id);
        let wasm_path = self.dir.join(&wasm_file);
        let tmp_wasm = wasm_path.with_extension("wasm.tmp");
        std::fs::write(&tmp_wasm, &bytes)
            .map_err(|e| PluginError::Io(format!("write wasm temp file: {e}")))?;
        std::fs::rename(&tmp_wasm, &wasm_path)
            .map_err(|e| PluginError::Io(format!("rename wasm file: {e}")))?;

        let mut items = self.load_unlocked()?;
        let installed = InstalledPlugin {
            id: req.id.clone(),
            name: req.name.trim().to_string(),
            version: req.version.trim().to_string(),
            kind: req.kind,
            description: req.description.trim().to_string(),
            wasm_file,
            sha256: digest,
            enabled: true,
            installed_at: chrono::Utc::now().to_rfc3339(),
        };

        if let Some(existing) = items.iter_mut().find(|p| p.id == req.id) {
            *existing = installed.clone();
        } else {
            items.push(installed.clone());
        }
        self.save_unlocked(&items)?;
        Ok(installed)
    }

    /// Enables or disables an installed plugin by `id`.
    ///
    /// # Errors
    /// Returns [`PluginError::NotFound`] if `id` is not installed.
    pub fn set_enabled(&self, id: &str, enabled: bool) -> Result<InstalledPlugin, PluginError> {
        let _g = self.lock.lock().unwrap_or_else(PoisonError::into_inner);
        let mut items = self.load_unlocked()?;
        let Some(item) = items.iter_mut().find(|p| p.id == id) else {
            return Err(PluginError::NotFound(id.to_string()));
        };
        item.enabled = enabled;
        let updated = item.clone();
        self.save_unlocked(&items)?;
        Ok(updated)
    }

    /// Uninstalls a plugin by `id` and deletes its `.wasm` binary from disk.
    ///
    /// # Errors
    /// Returns [`PluginError::NotFound`] if `id` is not installed.
    pub fn uninstall(&self, id: &str) -> Result<(), PluginError> {
        let _g = self.lock.lock().unwrap_or_else(PoisonError::into_inner);
        let mut items = self.load_unlocked()?;
        let Some(pos) = items.iter().position(|p| p.id == id) else {
            return Err(PluginError::NotFound(id.to_string()));
        };
        let removed = items.remove(pos);
        self.save_unlocked(&items)?;
        let wasm_path = self.dir.join(&removed.wasm_file);
        let _ = std::fs::remove_file(wasm_path);
        Ok(())
    }

    /// Returns available plugins from the built-in registry catalog.
    pub fn catalog(&self) -> Vec<CatalogPlugin> {
        vec![
            CatalogPlugin {
                id: "smeltd-pii-mask".to_string(),
                name: "PII Masker".to_string(),
                version: "0.1.0".to_string(),
                kind: "node".to_string(),
                description: "Masks emails, phone numbers, and national IDs in JSON records."
                    .to_string(),
                url: "https://registry.smeltd.io/plugins/smeltd-pii-mask".to_string(),
            },
            CatalogPlugin {
                id: "smeltd-json-flatten".to_string(),
                name: "JSON Flattener".to_string(),
                version: "0.1.0".to_string(),
                kind: "node".to_string(),
                description: "Flattens nested JSON objects into dot-delimited columns.".to_string(),
                url: "https://registry.smeltd.io/plugins/smeltd-json-flatten".to_string(),
            },
            CatalogPlugin {
                id: "smeltd-sla-gate".to_string(),
                name: "SLA Gate Task".to_string(),
                version: "0.1.0".to_string(),
                kind: "task".to_string(),
                description: "Checks minimum row-count and freshness thresholds in workflows."
                    .to_string(),
                url: "https://registry.smeltd.io/plugins/smeltd-sla-gate".to_string(),
            },
        ]
    }

    /// Reads `registry.json` while `self.lock` is held.
    fn load_unlocked(&self) -> Result<Vec<InstalledPlugin>, PluginError> {
        match std::fs::read(&self.index_path) {
            Ok(bytes) => serde_json::from_slice(&bytes)
                .map_err(|e| PluginError::Io(format!("parse registry.json: {e}"))),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(Vec::new()),
            Err(e) => Err(PluginError::Io(format!("read registry.json: {e}"))),
        }
    }

    /// Atomically writes `registry.json` while `self.lock` is held.
    fn save_unlocked(&self, items: &[InstalledPlugin]) -> Result<(), PluginError> {
        std::fs::create_dir_all(&self.dir)
            .map_err(|e| PluginError::Io(format!("create plugins dir: {e}")))?;
        let tmp = self.index_path.with_extension("json.tmp");
        let bytes = serde_json::to_vec_pretty(items)
            .map_err(|e| PluginError::Io(format!("serialize registry.json: {e}")))?;
        std::fs::write(&tmp, bytes)
            .map_err(|e| PluginError::Io(format!("write registry temp file: {e}")))?;
        std::fs::rename(&tmp, &self.index_path)
            .map_err(|e| PluginError::Io(format!("rename registry.json: {e}")))?;
        Ok(())
    }
}

/// Validates that a plugin ID is safe for filenames and URLs.
fn validate_plugin_id(id: &str) -> Result<(), PluginError> {
    if id.is_empty() || id.len() > 64 {
        return Err(PluginError::Invalid(
            "plugin `id` must be 1–64 characters".to_string(),
        ));
    }
    let valid = id.bytes().enumerate().all(|(i, b)| {
        if i == 0 {
            b.is_ascii_lowercase() || b.is_ascii_digit()
        } else {
            b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'_'
        }
    });
    if !valid {
        return Err(PluginError::Invalid(
            "plugin `id` must match `[a-z0-9][a-z0-9-_]*`".to_string(),
        ));
    }
    Ok(())
}
