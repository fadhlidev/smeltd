//! Persistent Data Service registry (`.smeltd/data-services.json`) and
//! in-memory Arrow [`RecordBatch`] TTL cache.

use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::{Mutex, PoisonError};
use std::time::{Duration, Instant};

use arrow_array::RecordBatch;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use utoipa::ToSchema;

/// One virtual Data Service exposing a pipeline's output over REST and SQL.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct DataService {
    /// Unique lowercase service identifier (also the virtual SQL table name).
    pub id: String,
    /// Human-readable display name.
    pub name: String,
    /// Project-relative pipeline file (`*.pipeline.yaml`).
    pub pipeline_path: String,
    /// Optional node ID whose output is exposed (defaults to the pipeline's last node).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_node: Option<String>,
    /// Optional environment name (`env/<name>.yaml`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub env: Option<String>,
    /// In-memory result cache TTL in seconds (`0` disables caching).
    #[serde(default)]
    pub cache_ttl_secs: u64,
    /// Short description shown in Studio and API docs.
    #[serde(default)]
    pub description: String,
    /// Default parameters merged with per-request parameters.
    #[serde(default)]
    #[schema(value_type = Object)]
    pub default_params: BTreeMap<String, Value>,
}

/// Errors produced by [`DataServiceStore`].
#[derive(Debug, thiserror::Error)]
pub enum DataServiceError {
    /// Invalid service definition.
    #[error("{0}")]
    Invalid(String),
    /// Service ID not found.
    #[error("data service `{0}` not found")]
    NotFound(String),
    /// Filesystem persistence error.
    #[error("data service store error: {0}")]
    Io(String),
}

/// Cached Arrow batches with expiration timestamp.
struct CacheEntry {
    /// Expiration instant.
    expires_at: Instant,
    /// Cached Arrow batches.
    batches: Vec<RecordBatch>,
}

/// Thread-safe store and TTL cache for registered [`DataService`] definitions.
pub struct DataServiceStore {
    /// Path to `.smeltd/data-services.json`.
    path: PathBuf,
    /// Serializes JSON read/write cycles.
    lock: Mutex<()>,
    /// In-memory TTL cache keyed by `<service_id>:<canonical_params>`.
    cache: Mutex<HashMap<String, CacheEntry>>,
}

impl DataServiceStore {
    /// Opens a [`DataServiceStore`] under `<project_dir>/.smeltd/data-services.json`.
    pub fn for_project(project_dir: &Path) -> Self {
        Self {
            path: project_dir.join(".smeltd/data-services.json"),
            lock: Mutex::new(()),
            cache: Mutex::new(HashMap::new()),
        }
    }

    /// Lists all registered data services sorted by `id`.
    ///
    /// # Errors
    /// Returns [`DataServiceError::Io`] if the store file cannot be read.
    pub fn list(&self) -> Result<Vec<DataService>, DataServiceError> {
        let _g = self.lock.lock().unwrap_or_else(PoisonError::into_inner);
        let mut items = self.load_unlocked()?;
        items.sort_by(|a, b| a.id.cmp(&b.id));
        Ok(items)
    }

    /// Returns a single [`DataService`] by `id`.
    ///
    /// # Errors
    /// Returns [`DataServiceError::NotFound`] if absent.
    pub fn get(&self, id: &str) -> Result<DataService, DataServiceError> {
        let _g = self.lock.lock().unwrap_or_else(PoisonError::into_inner);
        self.load_unlocked()?
            .into_iter()
            .find(|s| s.id == id)
            .ok_or_else(|| DataServiceError::NotFound(id.to_string()))
    }

    /// Validates and creates or updates a [`DataService`], invalidating its cache.
    ///
    /// # Errors
    /// Returns [`DataServiceError::Invalid`] if `id`, `name`, or `pipeline_path` is invalid.
    pub fn upsert(&self, svc: DataService) -> Result<DataService, DataServiceError> {
        validate_service(&svc)?;
        let _g = self.lock.lock().unwrap_or_else(PoisonError::into_inner);
        let mut items = self.load_unlocked()?;
        if let Some(existing) = items.iter_mut().find(|s| s.id == svc.id) {
            *existing = svc.clone();
        } else {
            items.push(svc.clone());
        }
        self.save_unlocked(&items)?;
        self.invalidate_cache(&svc.id);
        Ok(svc)
    }

    /// Deletes a [`DataService`] by `id` and invalidates its cached results.
    ///
    /// # Errors
    /// Returns [`DataServiceError::NotFound`] if absent.
    pub fn delete(&self, id: &str) -> Result<(), DataServiceError> {
        let _g = self.lock.lock().unwrap_or_else(PoisonError::into_inner);
        let mut items = self.load_unlocked()?;
        let Some(pos) = items.iter().position(|s| s.id == id) else {
            return Err(DataServiceError::NotFound(id.to_string()));
        };
        items.remove(pos);
        self.save_unlocked(&items)?;
        self.invalidate_cache(id);
        Ok(())
    }

    /// Looks up a fresh cache entry for `cache_key`.
    pub fn cache_get(&self, cache_key: &str) -> Option<Vec<RecordBatch>> {
        let mut guard = self.cache.lock().unwrap_or_else(PoisonError::into_inner);
        let now = Instant::now();
        if let Some(entry) = guard.get(cache_key) {
            if entry.expires_at > now {
                return Some(entry.batches.clone());
            }
            guard.remove(cache_key);
        }
        None
    }

    /// Inserts `batches` into the in-memory cache for `ttl_secs` seconds.
    pub fn cache_put(&self, cache_key: String, batches: Vec<RecordBatch>, ttl_secs: u64) {
        if ttl_secs == 0 {
            return;
        }
        let mut guard = self.cache.lock().unwrap_or_else(PoisonError::into_inner);
        guard.insert(
            cache_key,
            CacheEntry {
                expires_at: Instant::now() + Duration::from_secs(ttl_secs),
                batches,
            },
        );
    }

    /// Evicts all cache entries belonging to `service_id`.
    fn invalidate_cache(&self, service_id: &str) {
        let prefix = format!("{service_id}:");
        let mut guard = self.cache.lock().unwrap_or_else(PoisonError::into_inner);
        guard.retain(|k, _| !k.starts_with(&prefix));
    }

    /// Reads `data-services.json` while `self.lock` is held.
    fn load_unlocked(&self) -> Result<Vec<DataService>, DataServiceError> {
        match std::fs::read(&self.path) {
            Ok(bytes) => serde_json::from_slice(&bytes)
                .map_err(|e| DataServiceError::Io(format!("parse data-services.json: {e}"))),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(Vec::new()),
            Err(e) => Err(DataServiceError::Io(format!(
                "read data-services.json: {e}"
            ))),
        }
    }

    /// Atomically writes `data-services.json` while `self.lock` is held.
    fn save_unlocked(&self, items: &[DataService]) -> Result<(), DataServiceError> {
        if let Some(parent) = self.path.parent() {
            std::fs::create_dir_all(parent)
                .map_err(|e| DataServiceError::Io(format!("create .smeltd dir: {e}")))?;
        }
        let tmp = self.path.with_extension("json.tmp");
        let bytes = serde_json::to_vec_pretty(items)
            .map_err(|e| DataServiceError::Io(format!("serialize data-services.json: {e}")))?;
        std::fs::write(&tmp, bytes)
            .map_err(|e| DataServiceError::Io(format!("write data-services temp: {e}")))?;
        std::fs::rename(&tmp, &self.path)
            .map_err(|e| DataServiceError::Io(format!("rename data-services.json: {e}")))?;
        Ok(())
    }
}

/// Validates a [`DataService`] identifier and required fields.
fn validate_service(svc: &DataService) -> Result<(), DataServiceError> {
    if svc.id.is_empty()
        || svc.id.len() > 64
        || !svc.id.bytes().enumerate().all(|(i, b)| {
            if i == 0 {
                b.is_ascii_lowercase() || b == b'_'
            } else {
                b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_'
            }
        })
    {
        return Err(DataServiceError::Invalid(
            "data service `id` must be a valid lowercase SQL identifier (`[a-z_][a-z0-9_]*`)"
                .to_string(),
        ));
    }
    if svc.name.trim().is_empty() {
        return Err(DataServiceError::Invalid(
            "data service `name` must not be blank".to_string(),
        ));
    }
    if svc.pipeline_path.trim().is_empty() {
        return Err(DataServiceError::Invalid(
            "data service `pipeline_path` must not be blank".to_string(),
        ));
    }
    Ok(())
}
