//! Trigger rule persistence (`.smeltd/triggers.json`) and constant-time
//! HMAC-SHA256 webhook signature verification.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, PoisonError};

use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;
use utoipa::ToSchema;

/// Kind of event that fires a [`TriggerRule`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum TriggerKind {
    /// Incoming HTTP webhook (`POST /api/v1/triggers/{id}`) with optional HMAC-SHA256 verification.
    Webhook,
    /// Incoming REST trigger (`POST /api/v1/triggers/{id}`).
    Rest,
    /// S3-compatible object landing watcher (`prefix` + optional `glob`).
    S3Landing,
    /// Kafka topic message event watcher.
    KafkaMessage,
}

/// Configuration for an S3 file-landing event trigger.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct S3TriggerConfig {
    /// S3 bucket name.
    pub bucket: String,
    /// Optional custom S3 endpoint URL (e.g. RustFS / MinIO).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<String>,
    /// AWS region (default `"us-east-1"`).
    #[serde(default = "default_region")]
    pub region: String,
    /// Optional key prefix to watch.
    #[serde(default)]
    pub prefix: String,
    /// Optional filename glob pattern (e.g. `"*.csv"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub glob: Option<String>,
    /// Optional access key ID.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub access_key_id: Option<String>,
    /// Optional secret access key.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub secret_access_key: Option<String>,
}

/// Default AWS region.
fn default_region() -> String {
    "us-east-1".to_string()
}

/// Configuration for a Kafka message event trigger.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct KafkaTriggerConfig {
    /// Bootstrap broker addresses (`host:port`).
    pub brokers: Vec<String>,
    /// Kafka topic to watch.
    pub topic: String,
    /// Partition index to watch (default `0`).
    #[serde(default)]
    pub partition: i32,
}

/// A configured trigger rule persisted in `.smeltd/triggers.json`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct TriggerRule {
    /// Unique lowercase trigger ID used in `POST /api/v1/triggers/{id}`.
    pub id: String,
    /// Human-readable trigger name.
    pub name: String,
    /// Trigger kind (`webhook`, `rest`, `s3_landing`, `kafka_message`).
    pub kind: TriggerKind,
    /// Project-relative pipeline or workflow path to execute.
    pub definition_path: String,
    /// Optional environment name (`env/<name>.yaml`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub env: Option<String>,
    /// Whether this trigger is enabled (default `true`).
    #[serde(default = "yes")]
    pub enabled: bool,
    /// Optional HMAC-SHA256 shared secret for webhook signature verification.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub secret: Option<String>,
    /// S3 watcher settings when `kind == s3_landing`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub s3: Option<S3TriggerConfig>,
    /// Kafka watcher settings when `kind == kafka_message`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kafka: Option<KafkaTriggerConfig>,
    /// Default parameters merged with incoming trigger payload parameters.
    #[serde(default)]
    #[schema(value_type = Object)]
    pub default_params: BTreeMap<String, Value>,
}

/// Default `true` for serde.
const fn yes() -> bool {
    true
}

/// Errors produced by [`TriggerStore`].
#[derive(Debug, thiserror::Error)]
pub enum TriggerError {
    /// Invalid trigger rule configuration.
    #[error("{0}")]
    Invalid(String),
    /// Trigger ID not found.
    #[error("trigger `{0}` not found")]
    NotFound(String),
    /// Filesystem persistence error.
    #[error("trigger store error: {0}")]
    Io(String),
}

/// Thread-safe JSON store for trigger definitions under `<project>/.smeltd/triggers.json`.
pub struct TriggerStore {
    /// Path to `.smeltd/triggers.json`.
    path: PathBuf,
    /// Serializes read/write cycles.
    lock: Mutex<()>,
}

impl TriggerStore {
    /// Opens a [`TriggerStore`] for `project_dir`.
    pub fn for_project(project_dir: &Path) -> Self {
        Self {
            path: project_dir.join(".smeltd/triggers.json"),
            lock: Mutex::new(()),
        }
    }

    /// Lists all configured triggers sorted by `id`.
    ///
    /// # Errors
    /// Returns [`TriggerError::Io`] if the file cannot be read.
    pub fn list(&self) -> Result<Vec<TriggerRule>, TriggerError> {
        let _g = self.lock.lock().unwrap_or_else(PoisonError::into_inner);
        let mut items = self.load_unlocked()?;
        items.sort_by(|a, b| a.id.cmp(&b.id));
        Ok(items)
    }

    /// Returns a single trigger by `id`.
    ///
    /// # Errors
    /// Returns [`TriggerError::NotFound`] if absent.
    pub fn get(&self, id: &str) -> Result<TriggerRule, TriggerError> {
        let _g = self.lock.lock().unwrap_or_else(PoisonError::into_inner);
        self.load_unlocked()?
            .into_iter()
            .find(|t| t.id == id)
            .ok_or_else(|| TriggerError::NotFound(id.to_string()))
    }

    /// Validates and creates or updates a [`TriggerRule`].
    ///
    /// # Errors
    /// Returns [`TriggerError::Invalid`] if required fields are missing or invalid.
    pub fn upsert(&self, rule: TriggerRule) -> Result<TriggerRule, TriggerError> {
        validate_trigger(&rule)?;
        let _g = self.lock.lock().unwrap_or_else(PoisonError::into_inner);
        let mut items = self.load_unlocked()?;
        if let Some(existing) = items.iter_mut().find(|t| t.id == rule.id) {
            *existing = rule.clone();
        } else {
            items.push(rule.clone());
        }
        self.save_unlocked(&items)?;
        Ok(rule)
    }

    /// Deletes a trigger by `id`.
    ///
    /// # Errors
    /// Returns [`TriggerError::NotFound`] if absent.
    pub fn delete(&self, id: &str) -> Result<(), TriggerError> {
        let _g = self.lock.lock().unwrap_or_else(PoisonError::into_inner);
        let mut items = self.load_unlocked()?;
        let Some(pos) = items.iter().position(|t| t.id == id) else {
            return Err(TriggerError::NotFound(id.to_string()));
        };
        items.remove(pos);
        self.save_unlocked(&items)
    }

    /// Reads triggers while `self.lock` is held.
    fn load_unlocked(&self) -> Result<Vec<TriggerRule>, TriggerError> {
        match std::fs::read(&self.path) {
            Ok(bytes) => serde_json::from_slice(&bytes)
                .map_err(|e| TriggerError::Io(format!("parse triggers.json: {e}"))),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(Vec::new()),
            Err(e) => Err(TriggerError::Io(format!("read triggers.json: {e}"))),
        }
    }

    /// Atomically writes triggers while `self.lock` is held.
    fn save_unlocked(&self, items: &[TriggerRule]) -> Result<(), TriggerError> {
        if let Some(parent) = self.path.parent() {
            std::fs::create_dir_all(parent)
                .map_err(|e| TriggerError::Io(format!("create .smeltd dir: {e}")))?;
        }
        let tmp = self.path.with_extension("json.tmp");
        let bytes = serde_json::to_vec_pretty(items)
            .map_err(|e| TriggerError::Io(format!("serialize triggers.json: {e}")))?;
        std::fs::write(&tmp, bytes)
            .map_err(|e| TriggerError::Io(format!("write triggers temp: {e}")))?;
        std::fs::rename(&tmp, &self.path)
            .map_err(|e| TriggerError::Io(format!("rename triggers.json: {e}")))?;
        Ok(())
    }
}

/// Validates a [`TriggerRule`] before persistence.
fn validate_trigger(rule: &TriggerRule) -> Result<(), TriggerError> {
    if rule.id.is_empty()
        || rule.id.len() > 64
        || !rule
            .id
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'_')
    {
        return Err(TriggerError::Invalid(
            "trigger `id` must be 1–64 lowercase alphanumeric, `-`, or `_` characters".to_string(),
        ));
    }
    if rule.name.trim().is_empty() {
        return Err(TriggerError::Invalid(
            "trigger `name` must not be blank".to_string(),
        ));
    }
    if rule.definition_path.trim().is_empty() {
        return Err(TriggerError::Invalid(
            "trigger `definition_path` must not be blank".to_string(),
        ));
    }
    if rule.kind == TriggerKind::S3Landing && rule.s3.is_none() {
        return Err(TriggerError::Invalid(
            "`s3` config is required when `kind` is `s3_landing`".to_string(),
        ));
    }
    if rule.kind == TriggerKind::KafkaMessage && rule.kafka.is_none() {
        return Err(TriggerError::Invalid(
            "`kafka` config is required when `kind` is `kafka_message`".to_string(),
        ));
    }
    Ok(())
}

/// Computes RFC 2104 HMAC-SHA256 of `message` with `key` and returns lowercase hex.
pub fn hmac_sha256_hex(key: &[u8], message: &[u8]) -> String {
    const BLOCK_SIZE: usize = 64;
    let mut key_block = [0u8; BLOCK_SIZE];
    if key.len() > BLOCK_SIZE {
        let hashed = Sha256::digest(key);
        key_block[..hashed.len()].copy_from_slice(&hashed);
    } else {
        key_block[..key.len()].copy_from_slice(key);
    }

    let mut o_key_pad = [0x5cu8; BLOCK_SIZE];
    let mut i_key_pad = [0x36u8; BLOCK_SIZE];
    for i in 0..BLOCK_SIZE {
        o_key_pad[i] ^= key_block[i];
        i_key_pad[i] ^= key_block[i];
    }

    let mut inner = Sha256::new();
    inner.update(i_key_pad);
    inner.update(message);
    let inner_hash = inner.finalize();

    let mut outer = Sha256::new();
    outer.update(o_key_pad);
    outer.update(inner_hash);
    outer
        .finalize()
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

/// Verifies an `X-Smeltd-Signature` header (`sha256=<hex>` or raw `<hex>`) in constant time.
pub fn verify_hmac_sha256(secret: &str, body: &[u8], header_value: &str) -> bool {
    let provided = header_value
        .trim()
        .strip_prefix("sha256=")
        .unwrap_or(header_value.trim())
        .to_ascii_lowercase();
    let expected = hmac_sha256_hex(secret.as_bytes(), body);
    if provided.len() != expected.len() {
        return false;
    }
    bool::from(provided.as_bytes().ct_eq(expected.as_bytes()))
}
