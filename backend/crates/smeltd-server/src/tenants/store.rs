//! Isolated multi-tenant workspace management.
//!
//! When `SMELTD_TENANTS_DIR` is set, each tenant `<id>` owns an isolated
//! directory `<tenants_dir>/<id>/` with its own capability-bounded [`Files`]
//! handle, [`Project`], [`StoreLocation`] (encrypted secrets), [`Runs`], and
//! [`AuditLog`].

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use chrono::Utc;
use serde::{Deserialize, Serialize};
use smeltd_engine::secrets::StoreLocation;
use utoipa::ToSchema;

use crate::audit::AuditLog;
use crate::files::Files;
use crate::project::Project;
use crate::runs::{History, Retention, Runs};

/// Environment variable enabling multi-tenant mode and setting the root folder.
pub const TENANTS_DIR_ENV: &str = "SMELTD_TENANTS_DIR";

/// Reserved default tenant identifier (cannot be deleted).
pub const DEFAULT_TENANT: &str = "default";

/// HTTP request header selecting the target tenant workspace.
pub const TENANT_HEADER: &str = "x-smeltd-tenant";

/// Metadata persisted in `<tenants_dir>/<id>/.smeltd/tenant.yaml`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct TenantInfo {
    /// Unique tenant identifier (`[a-z0-9][a-z0-9_-]*`, max 64 chars).
    pub id: String,
    /// Human-readable workspace name.
    pub display_name: String,
    /// UTC creation timestamp (RFC 3339).
    pub created_at: String,
}

/// Isolated runtime handles for one tenant workspace.
pub struct TenantWorkspace {
    /// Tenant identifier.
    pub id: String,
    /// Tenant's project descriptor.
    pub project: Arc<Project>,
    /// Capability-bounded file handle rooted at the tenant folder.
    pub files: Arc<Files>,
    /// Tenant-isolated encrypted secret store location.
    pub secrets: StoreLocation,
    /// Tenant-isolated run registry and history.
    pub runs: Arc<Runs>,
    /// Tenant-isolated audit log.
    pub audit: Arc<AuditLog>,
}

/// Errors returned by [`TenantManager`].
#[derive(Debug, thiserror::Error)]
pub enum TenantError {
    /// Invalid tenant ID format.
    #[error("invalid tenant id `{0}`: use lowercase letters, digits, `_`, or `-` (1..=64 chars)")]
    InvalidId(String),
    /// Tenant already exists.
    #[error("tenant `{0}` already exists")]
    AlreadyExists(String),
    /// Tenant does not exist.
    #[error("tenant `{0}` not found")]
    NotFound(String),
    /// Attempted to delete the reserved `default` tenant.
    #[error("cannot delete the default tenant")]
    CannotDeleteDefault,
    /// Multi-tenant mode is not enabled on this server.
    #[error("multi-tenant mode is not enabled (set {TENANTS_DIR_ENV})")]
    Disabled,
    /// Filesystem or initialization error.
    #[error("tenant storage error: {0}")]
    Io(String),
}

/// Validates a tenant identifier: 1..=64 lowercase ASCII letters, digits, `_`,
/// or `-`, starting with an ASCII letter or digit.
pub fn is_tenant_id(id: &str) -> bool {
    let mut chars = id.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    id.len() <= 64
        && (first.is_ascii_lowercase() || first.is_ascii_digit())
        && chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_' || c == '-')
}

/// Manages isolated tenant workspaces under a root directory.
pub struct TenantManager {
    /// Root folder holding `<id>/` workspaces, or `None` in single-project mode.
    root: Option<PathBuf>,
    /// Cached initialized workspaces by tenant ID.
    cache: Mutex<HashMap<String, Arc<TenantWorkspace>>>,
}

impl TenantManager {
    /// Builds a [`TenantManager`] from `SMELTD_TENANTS_DIR` (disabled when unset).
    pub fn from_env() -> Self {
        let root = std::env::var(TENANTS_DIR_ENV)
            .ok()
            .map(|v| v.trim().to_owned())
            .filter(|v| !v.is_empty())
            .map(PathBuf::from);
        match root {
            Some(dir) => Self::open(dir),
            None => Self::disabled(),
        }
    }

    /// Single-project mode (multi-tenant routes report `enabled: false`).
    pub fn disabled() -> Self {
        Self {
            root: None,
            cache: Mutex::new(HashMap::new()),
        }
    }

    /// Opens a multi-tenant root directory, creating it and the `default`
    /// tenant workspace if absent.
    pub fn open(root: PathBuf) -> Self {
        let mgr = Self {
            root: Some(root),
            cache: Mutex::new(HashMap::new()),
        };
        if let Some(dir) = &mgr.root {
            let _ = std::fs::create_dir_all(dir);
            if !dir.join(DEFAULT_TENANT).exists() {
                let _ = mgr.create(DEFAULT_TENANT, "Default Workspace");
            }
        }
        mgr
    }

    /// Returns `true` when multi-tenant mode is enabled.
    pub fn enabled(&self) -> bool {
        self.root.is_some()
    }

    /// Returns the root folder if multi-tenant mode is enabled.
    fn root(&self) -> Result<&Path, TenantError> {
        self.root.as_deref().ok_or(TenantError::Disabled)
    }

    /// Lists all provisioned tenants sorted by ID.
    ///
    /// # Errors
    /// Directory read failure.
    pub fn list(&self) -> Result<Vec<TenantInfo>, TenantError> {
        let Some(root) = &self.root else {
            return Ok(Vec::new());
        };
        let entries = std::fs::read_dir(root).map_err(|e| TenantError::Io(e.to_string()))?;
        let mut out = Vec::new();
        for entry in entries.flatten() {
            if !entry.path().is_dir() {
                continue;
            }
            let Some(id) = entry.file_name().to_str().map(str::to_owned) else {
                continue;
            };
            if !is_tenant_id(&id) {
                continue;
            }
            out.push(read_meta(&entry.path(), &id));
        }
        out.sort_by(|a, b| a.id.cmp(&b.id));
        Ok(out)
    }

    /// Returns metadata for tenant `id`.
    ///
    /// # Errors
    /// Invalid ID, disabled mode, or tenant not found.
    pub fn get_info(&self, id: &str) -> Result<TenantInfo, TenantError> {
        let root = self.root()?;
        if !is_tenant_id(id) {
            return Err(TenantError::InvalidId(id.to_owned()));
        }
        let dir = root.join(id);
        if !dir.is_dir() {
            return Err(TenantError::NotFound(id.to_owned()));
        }
        Ok(read_meta(&dir, id))
    }

    /// Provisions a new isolated workspace for tenant `id`.
    ///
    /// # Errors
    /// Disabled mode, invalid ID, already exists, or filesystem failure.
    pub fn create(&self, id: &str, display_name: &str) -> Result<TenantInfo, TenantError> {
        let root = self.root()?;
        if !is_tenant_id(id) {
            return Err(TenantError::InvalidId(id.to_owned()));
        }
        let dir = root.join(id);
        if dir.exists() {
            return Err(TenantError::AlreadyExists(id.to_owned()));
        }
        for sub in ["connections", "storages", "env", "schedules", ".smeltd"] {
            std::fs::create_dir_all(dir.join(sub)).map_err(|e| TenantError::Io(e.to_string()))?;
        }
        let name = if display_name.trim().is_empty() {
            id.to_owned()
        } else {
            display_name.trim().to_owned()
        };
        let info = TenantInfo {
            id: id.to_owned(),
            display_name: name,
            created_at: Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
        };
        let yaml = serde_saphyr::to_string(&info)
            .map_err(|e| TenantError::Io(format!("serialize tenant metadata: {e}")))?;
        std::fs::write(dir.join(".smeltd/tenant.yaml"), yaml)
            .map_err(|e| TenantError::Io(e.to_string()))?;
        Ok(info)
    }

    /// Returns (and caches) the isolated [`TenantWorkspace`] for `id`.
    ///
    /// # Errors
    /// Disabled mode, invalid ID, missing tenant, or workspace open failure.
    pub fn workspace(&self, id: &str) -> Result<Arc<TenantWorkspace>, TenantError> {
        let root = self.root()?;
        if !is_tenant_id(id) {
            return Err(TenantError::InvalidId(id.to_owned()));
        }
        if let Some(ws) = self.cache.lock().unwrap_or_else(|e| e.into_inner()).get(id) {
            return Ok(Arc::clone(ws));
        }
        let dir = root.join(id);
        if !dir.is_dir() {
            return Err(TenantError::NotFound(id.to_owned()));
        }
        let project = Arc::new(Project::open(&dir).map_err(|e| TenantError::Io(e.to_string()))?);
        let files =
            Arc::new(Files::open(&project.dir).map_err(|e| TenantError::Io(e.to_string()))?);
        let secrets = StoreLocation {
            file: dir.join(".smeltd/secrets.json"),
            key_file: dir.join(".smeltd/master.key"),
            key: None,
        };
        let history = History::new(&dir);
        let runs = Arc::new(
            Runs::with_history(history, Retention::default())
                .map_err(|e| TenantError::Io(e.to_string()))?,
        );
        let audit = Arc::new(AuditLog::new(dir.join(".smeltd/audit.jsonl")));
        let ws = Arc::new(TenantWorkspace {
            id: id.to_owned(),
            project,
            files,
            secrets,
            runs,
            audit,
        });
        self.cache
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(id.to_owned(), Arc::clone(&ws));
        Ok(ws)
    }

    /// Deletes tenant `id` and all of its isolated workspace files.
    ///
    /// # Errors
    /// Disabled mode, invalid ID, `default` tenant, not found, or I/O error.
    pub fn delete(&self, id: &str) -> Result<(), TenantError> {
        let root = self.root()?;
        if !is_tenant_id(id) {
            return Err(TenantError::InvalidId(id.to_owned()));
        }
        if id == DEFAULT_TENANT {
            return Err(TenantError::CannotDeleteDefault);
        }
        let dir = root.join(id);
        if !dir.is_dir() {
            return Err(TenantError::NotFound(id.to_owned()));
        }
        self.cache
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(id);
        std::fs::remove_dir_all(&dir).map_err(|e| TenantError::Io(e.to_string()))
    }
}

/// Reads `<dir>/.smeltd/tenant.yaml` or synthesizes default metadata.
fn read_meta(dir: &Path, id: &str) -> TenantInfo {
    std::fs::read_to_string(dir.join(".smeltd/tenant.yaml"))
        .ok()
        .and_then(|s| serde_saphyr::from_str::<TenantInfo>(&s).ok())
        .unwrap_or_else(|| TenantInfo {
            id: id.to_owned(),
            display_name: id.to_owned(),
            created_at: String::new(),
        })
}
