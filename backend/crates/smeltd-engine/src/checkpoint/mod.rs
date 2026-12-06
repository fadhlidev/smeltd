//! Durable checkpoint and offset persistence for always-on streaming nodes
//! (`kafka_consumer`, `mqtt_consumer`, `postgres_cdc`, `mysql_cdc`).
//!
//! Checkpoints are stored as atomic JSON files under
//! `<project_dir>/.smeltd/checkpoints/<key>.json` so a crash or restart never
//! leaves a half-written offset file.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::vars::RunContext;

/// Relative directory under a project root holding checkpoint JSON files.
pub const CHECKPOINTS_DIR: &str = ".smeltd/checkpoints";

/// A persisted checkpoint payload.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Checkpoint {
    /// RFC 3339 UTC timestamp when this checkpoint was written.
    pub updated_at: String,
    /// Node-specific cursor values (e.g. Kafka partition offsets, Postgres LSN,
    /// MySQL binlog file/position).
    pub state: BTreeMap<String, serde_json::Value>,
}

impl Checkpoint {
    /// Returns an `i64` cursor value for `field`, if present and numeric.
    pub fn get_i64(&self, field: &str) -> Option<i64> {
        self.state.get(field).and_then(serde_json::Value::as_i64)
    }

    /// Returns a `u64` cursor value for `field`, if present and numeric.
    pub fn get_u64(&self, field: &str) -> Option<u64> {
        self.state.get(field).and_then(serde_json::Value::as_u64)
    }

    /// Returns a string cursor value for `field`, if present.
    pub fn get_str(&self, field: &str) -> Option<&str> {
        self.state.get(field).and_then(serde_json::Value::as_str)
    }
}

/// Filesystem-backed atomic checkpoint store.
#[derive(Debug, Clone)]
pub struct CheckpointStore {
    /// Directory where `<key>.json` files are stored.
    dir: PathBuf,
}

impl CheckpointStore {
    /// Opens a [`CheckpointStore`] rooted at `<base_dir>/.smeltd/checkpoints`.
    pub fn for_dir(base_dir: &Path) -> Self {
        Self {
            dir: base_dir.join(CHECKPOINTS_DIR),
        }
    }

    /// Opens a [`CheckpointStore`] using the active run's project directory
    /// (falling back to definition directory, then current directory).
    pub fn from_run_context(ctx: &RunContext) -> Self {
        let base = ctx.base_dir().unwrap_or_else(|| Path::new("."));
        Self::for_dir(base)
    }

    /// Resolves `key` into a safe filename under `self.dir` (no path traversal).
    fn path_for(&self, key: &str) -> PathBuf {
        let safe: String = key
            .chars()
            .map(|c| {
                if c.is_ascii_alphanumeric() || c == '-' || c == '_' || c == '.' {
                    c
                } else {
                    '_'
                }
            })
            .collect();
        let name = if safe.is_empty() || safe == "." || safe == ".." {
            "default".to_string()
        } else {
            safe
        };
        self.dir.join(format!("{name}.json"))
    }

    /// Loads the latest checkpoint for `key`, returning `Ok(None)` if absent.
    ///
    /// # Errors
    /// Returns an I/O or JSON parse error if the file exists but cannot be read.
    pub fn load(&self, key: &str) -> std::io::Result<Option<Checkpoint>> {
        let path = self.path_for(key);
        match std::fs::read(&path) {
            Ok(bytes) => {
                let cp: Checkpoint = serde_json::from_slice(&bytes)
                    .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
                Ok(Some(cp))
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// Atomically persists `state` as the checkpoint for `key`.
    ///
    /// # Errors
    /// Returns an I/O error if the directory or temp file cannot be written.
    pub fn save(
        &self,
        key: &str,
        state: BTreeMap<String, serde_json::Value>,
    ) -> std::io::Result<()> {
        std::fs::create_dir_all(&self.dir)?;
        let path = self.path_for(key);
        let tmp = path.with_extension("json.tmp");
        let cp = Checkpoint {
            updated_at: chrono::Utc::now().to_rfc3339(),
            state,
        };
        let bytes = serde_json::to_vec_pretty(&cp)
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
        std::fs::write(&tmp, bytes)?;
        std::fs::rename(&tmp, &path)?;
        Ok(())
    }

    /// Deletes the checkpoint file for `key` if it exists.
    ///
    /// # Errors
    /// Returns an I/O error for failures other than `NotFound`.
    pub fn delete(&self, key: &str) -> std::io::Result<()> {
        let path = self.path_for(key);
        match std::fs::remove_file(&path) {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(e),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trips_and_sanitizes_keys() {
        let dir = std::env::temp_dir().join(format!("smeltd-cp-test-{}", uuid::Uuid::now_v7()));
        let store = CheckpointStore::for_dir(&dir);

        assert!(store.load("orders/p0").expect("load empty").is_none());

        let mut state = BTreeMap::new();
        state.insert("0".to_string(), serde_json::json!(42));
        state.insert("lsn".to_string(), serde_json::json!("0/1A2B3C"));
        store.save("orders/p0", state).expect("save");

        let loaded = store.load("orders/p0").expect("load").expect("present");
        assert_eq!(loaded.get_i64("0"), Some(42));
        assert_eq!(loaded.get_u64("0"), Some(42));
        assert_eq!(loaded.get_str("lsn"), Some("0/1A2B3C"));

        // Overwrite atomically
        let mut next = BTreeMap::new();
        next.insert("0".to_string(), serde_json::json!(99));
        store.save("orders/p0", next).expect("overwrite");
        let loaded2 = store.load("orders/p0").expect("load2").expect("present2");
        assert_eq!(loaded2.get_i64("0"), Some(99));

        store.delete("orders/p0").expect("delete");
        assert!(store.load("orders/p0").expect("after delete").is_none());
        let _ = std::fs::remove_dir_all(&dir);
    }
}
