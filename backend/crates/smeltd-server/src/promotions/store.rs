//! Versioned releases and stage promotion (`dev -> staging -> prod`) with
//! immutable verified bundles and per-stage environment overrides.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use chrono::Utc;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest as _, Sha256};
use smeltd_engine::bundle::{ExportOptions, export_bundle_bytes, inspect_bundle_bytes};
use utoipa::ToSchema;
use uuid::Uuid;

/// Deployment lifecycle stage.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum Stage {
    /// Development stage (where releases are cut).
    Dev,
    /// Pre-production validation stage.
    Staging,
    /// Production stage.
    Prod,
}

impl Stage {
    /// Lowercase stage name (`"dev"`, `"staging"`, `"prod"`).
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Dev => "dev",
            Self::Staging => "staging",
            Self::Prod => "prod",
        }
    }

    /// Returns `true` for valid forward promotion transitions (`dev -> staging`,
    /// `staging -> prod`).
    pub const fn can_promote_to(self, target: Self) -> bool {
        matches!(
            (self, target),
            (Self::Dev, Self::Staging) | (Self::Staging, Self::Prod)
        )
    }
}

/// Immutable versioned release record stored under `.smeltd/releases/<version>/`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct ReleaseRecord {
    /// Release version label (e.g. `"1.0.0"`).
    pub version: String,
    /// UTC creation timestamp (RFC 3339).
    pub created_at: String,
    /// Actor who cut the release.
    pub created_by: String,
    /// Optional release notes.
    #[serde(default)]
    pub notes: String,
    /// SHA-256 hex digest of the immutable `bundle.zip`.
    pub sha256: String,
    /// Number of project files in the bundle.
    pub file_count: usize,
    /// Stages this version has reached.
    pub stages_promoted: Vec<Stage>,
    /// Per-stage environment variable overrides embedded in this release.
    #[serde(default)]
    pub env_overrides: BTreeMap<String, BTreeMap<String, Value>>,
}

/// One completed stage promotion event.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct PromotionEvent {
    /// Unique event ID (UUIDv7).
    pub id: String,
    /// Promoted release version.
    pub version: String,
    /// Source stage.
    pub from_stage: Stage,
    /// Target stage.
    pub to_stage: Stage,
    /// Actor who executed (or approved) the promotion.
    pub promoted_by: String,
    /// UTC promotion timestamp (RFC 3339).
    pub promoted_at: String,
    /// Environment file updated (e.g. `"staging"` or `"prod"`), if overrides existed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub env_applied: Option<String>,
}

/// Active version currently deployed to each stage.
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct StageState {
    /// Active version in `dev`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dev: Option<String>,
    /// Active version in `staging`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub staging: Option<String>,
    /// Active version in `prod`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prod: Option<String>,
}

/// Persisted promotion state file (`.smeltd/releases/stages.yaml`).
#[derive(Debug, Default, Clone, Serialize, Deserialize)]
struct PersistedState {
    /// Active version per stage.
    #[serde(default)]
    stages: StageState,
    /// Chronological promotion history.
    #[serde(default)]
    history: Vec<PromotionEvent>,
}

/// Overview returned by `GET /api/v1/releases`.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct ReleaseOverview {
    /// Active version per stage.
    pub stages: StageState,
    /// All cut releases sorted newest first.
    pub releases: Vec<ReleaseRecord>,
    /// Completed promotion history ordered newest first.
    pub history: Vec<PromotionEvent>,
}

/// Errors produced by [`PromotionStore`].
#[derive(Debug, thiserror::Error)]
pub enum PromotionError {
    /// Invalid release version string.
    #[error("invalid release version `{0}`: use letters, digits, `.`, `_`, or `-`")]
    InvalidVersion(String),
    /// Release version already exists.
    #[error("release `{0}` already exists")]
    AlreadyExists(String),
    /// Release version was not found.
    #[error("release `{0}` not found")]
    NotFound(String),
    /// Disallowed stage jump (e.g. `dev -> prod` without going through `staging`).
    #[error("cannot promote directly from `{from}` to `{to}`; follow dev -> staging -> prod")]
    InvalidTransition {
        /// Source stage.
        from: &'static str,
        /// Target stage.
        to: &'static str,
    },
    /// Release has not reached `from_stage` yet.
    #[error("release `{version}` has not been promoted to `{stage}` yet")]
    StageNotReached {
        /// Release version.
        version: String,
        /// Required source stage.
        stage: &'static str,
    },
    /// Bundle integrity check failed.
    #[error("release `{0}` bundle integrity check failed: {1}")]
    Integrity(String, String),
    /// Filesystem or serialization error.
    #[error("promotion store error: {0}")]
    Io(String),
}

/// Validates a release version label (`[A-Za-z0-9][A-Za-z0-9._-]{0,63}`).
pub fn is_valid_version(v: &str) -> bool {
    let mut chars = v.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    v.len() <= 64
        && first.is_ascii_alphanumeric()
        && !v.contains("..")
        && chars.all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-'))
}

/// Manages versioned project release bundles and `dev -> staging -> prod` promotions.
pub struct PromotionStore {
    /// Root project directory.
    project_dir: PathBuf,
    /// Serializes release/promotion state writes.
    lock: Mutex<()>,
}

impl PromotionStore {
    /// Opens a promotion store rooted at `project_dir`.
    pub fn new(project_dir: impl Into<PathBuf>) -> Self {
        Self {
            project_dir: project_dir.into(),
            lock: Mutex::new(()),
        }
    }

    /// Directory holding versioned releases (`.smeltd/releases`).
    fn releases_dir(&self) -> PathBuf {
        self.project_dir.join(".smeltd/releases")
    }

    /// Path to `stages.yaml`.
    fn state_path(&self) -> PathBuf {
        self.releases_dir().join("stages.yaml")
    }

    /// Snapshots the current project into an immutable versioned `dev` release bundle.
    ///
    /// # Errors
    /// Invalid version, duplicate version, or export/write error.
    pub fn cut_release(
        &self,
        version: &str,
        created_by: &str,
        notes: String,
        env_overrides: BTreeMap<String, BTreeMap<String, Value>>,
    ) -> Result<ReleaseRecord, PromotionError> {
        if !is_valid_version(version) {
            return Err(PromotionError::InvalidVersion(version.to_owned()));
        }
        let _guard = self.lock.lock().unwrap_or_else(|e| e.into_inner());
        let rel_dir = self.releases_dir().join(version);
        if rel_dir.exists() {
            return Err(PromotionError::AlreadyExists(version.to_owned()));
        }

        let (bytes, manifest) = export_bundle_bytes(
            &self.project_dir,
            ExportOptions {
                version: version.to_owned(),
                env_overrides: env_overrides.clone(),
            },
        )
        .map_err(|e| PromotionError::Io(e.to_string()))?;

        let sha256 = sha256_hex(&bytes);
        std::fs::create_dir_all(&rel_dir).map_err(|e| PromotionError::Io(e.to_string()))?;
        std::fs::write(rel_dir.join("bundle.zip"), &bytes)
            .map_err(|e| PromotionError::Io(e.to_string()))?;

        let record = ReleaseRecord {
            version: version.to_owned(),
            created_at: manifest.created_at,
            created_by: created_by.to_owned(),
            notes,
            sha256,
            file_count: manifest.entries.len(),
            stages_promoted: vec![Stage::Dev],
            env_overrides,
        };
        write_yaml(&rel_dir.join("release.yaml"), &record)?;

        let mut state = self.load_state();
        state.stages.dev = Some(version.to_owned());
        write_yaml(&self.state_path(), &state)?;
        Ok(record)
    }

    /// Validates that promoting `version` from `from_stage` to `to_stage` is legal
    /// without mutating state (used before queuing a prod approval request).
    ///
    /// # Errors
    /// Invalid transition, missing release, or stage prerequisite not met.
    pub fn validate_promotion(
        &self,
        version: &str,
        from_stage: Stage,
        to_stage: Stage,
    ) -> Result<ReleaseRecord, PromotionError> {
        if !is_valid_version(version) {
            return Err(PromotionError::InvalidVersion(version.to_owned()));
        }
        if !from_stage.can_promote_to(to_stage) {
            return Err(PromotionError::InvalidTransition {
                from: from_stage.as_str(),
                to: to_stage.as_str(),
            });
        }
        let _guard = self.lock.lock().unwrap_or_else(|e| e.into_inner());
        let record = self.read_release(version)?;
        if !record.stages_promoted.contains(&from_stage) {
            return Err(PromotionError::StageNotReached {
                version: version.to_owned(),
                stage: from_stage.as_str(),
            });
        }
        Ok(record)
    }

    /// Promotes `version` from `from_stage` to `to_stage`, verifying bundle
    /// checksum integrity and applying stage environment overrides into
    /// `env/<to_stage>.yaml`.
    ///
    /// # Errors
    /// Invalid transition, missing release, checksum failure, or I/O error.
    pub fn promote(
        &self,
        version: &str,
        from_stage: Stage,
        to_stage: Stage,
        promoted_by: &str,
        extra_overrides: BTreeMap<String, Value>,
    ) -> Result<PromotionEvent, PromotionError> {
        if !is_valid_version(version) {
            return Err(PromotionError::InvalidVersion(version.to_owned()));
        }
        if !from_stage.can_promote_to(to_stage) {
            return Err(PromotionError::InvalidTransition {
                from: from_stage.as_str(),
                to: to_stage.as_str(),
            });
        }
        let _guard = self.lock.lock().unwrap_or_else(|e| e.into_inner());
        let mut record = self.read_release(version)?;
        if !record.stages_promoted.contains(&from_stage) {
            return Err(PromotionError::StageNotReached {
                version: version.to_owned(),
                stage: from_stage.as_str(),
            });
        }

        // Verify immutable bundle archive integrity before promoting.
        let bundle_path = self.releases_dir().join(version).join("bundle.zip");
        let bytes = std::fs::read(&bundle_path).map_err(|e| PromotionError::Io(e.to_string()))?;
        let actual_sha = sha256_hex(&bytes);
        if actual_sha != record.sha256 {
            return Err(PromotionError::Integrity(
                version.to_owned(),
                format!("expected sha256 {}, got {actual_sha}", record.sha256),
            ));
        }
        inspect_bundle_bytes(&bytes)
            .map_err(|e| PromotionError::Integrity(version.to_owned(), e.to_string()))?;

        // Merge release-level stage overrides + promotion-level overrides into env/<stage>.yaml.
        let stage_name = to_stage.as_str();
        let mut merged_overrides = record
            .env_overrides
            .get(stage_name)
            .cloned()
            .unwrap_or_default();
        for (k, v) in extra_overrides {
            merged_overrides.insert(k, v);
        }
        let env_applied = if !merged_overrides.is_empty() {
            apply_stage_env(&self.project_dir, stage_name, &merged_overrides)?;
            Some(stage_name.to_owned())
        } else {
            None
        };

        if !record.stages_promoted.contains(&to_stage) {
            record.stages_promoted.push(to_stage);
            write_yaml(
                &self.releases_dir().join(version).join("release.yaml"),
                &record,
            )?;
        }

        let event = PromotionEvent {
            id: Uuid::now_v7().to_string(),
            version: version.to_owned(),
            from_stage,
            to_stage,
            promoted_by: promoted_by.to_owned(),
            promoted_at: Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
            env_applied,
        };
        let mut state = self.load_state();
        match to_stage {
            Stage::Dev => state.stages.dev = Some(version.to_owned()),
            Stage::Staging => state.stages.staging = Some(version.to_owned()),
            Stage::Prod => state.stages.prod = Some(version.to_owned()),
        }
        state.history.push(event.clone());
        write_yaml(&self.state_path(), &state)?;
        Ok(event)
    }

    /// Returns all releases, active stage versions, and promotion history.
    ///
    /// # Errors
    /// Directory read failure.
    pub fn list(&self) -> Result<ReleaseOverview, PromotionError> {
        let _guard = self.lock.lock().unwrap_or_else(|e| e.into_inner());
        let state = self.load_state();
        let dir = self.releases_dir();
        let mut releases = Vec::new();
        if dir.is_dir() {
            for entry in std::fs::read_dir(&dir)
                .map_err(|e| PromotionError::Io(e.to_string()))?
                .flatten()
            {
                let meta = entry.path().join("release.yaml");
                if let Ok(text) = std::fs::read_to_string(&meta)
                    && let Ok(rec) = serde_saphyr::from_str::<ReleaseRecord>(&text)
                {
                    releases.push(rec);
                }
            }
        }
        releases.sort_by(|a, b| {
            b.created_at
                .cmp(&a.created_at)
                .then(b.version.cmp(&a.version))
        });
        let mut history = state.history;
        history.reverse();
        Ok(ReleaseOverview {
            stages: state.stages,
            releases,
            history,
        })
    }

    /// Reads one release's `release.yaml`.
    fn read_release(&self, version: &str) -> Result<ReleaseRecord, PromotionError> {
        let path = self.releases_dir().join(version).join("release.yaml");
        let text = std::fs::read_to_string(&path)
            .map_err(|_| PromotionError::NotFound(version.to_owned()))?;
        serde_saphyr::from_str(&text).map_err(|e| PromotionError::Io(e.to_string()))
    }

    /// Loads `stages.yaml`, returning an empty state when absent.
    fn load_state(&self) -> PersistedState {
        std::fs::read_to_string(self.state_path())
            .ok()
            .and_then(|t| serde_saphyr::from_str(&t).ok())
            .unwrap_or_default()
    }
}

/// Merges `overrides` into `<project_dir>/env/<stage>.yaml`.
fn apply_stage_env(
    project_dir: &Path,
    stage: &str,
    overrides: &BTreeMap<String, Value>,
) -> Result<(), PromotionError> {
    let env_dir = project_dir.join("env");
    std::fs::create_dir_all(&env_dir).map_err(|e| PromotionError::Io(e.to_string()))?;
    let path = env_dir.join(format!("{stage}.yaml"));
    let mut merged: BTreeMap<String, Value> = match std::fs::read_to_string(&path) {
        Ok(text) => smeltd_spec::env_file::parse_env_file(&text).unwrap_or_default(),
        Err(_) => BTreeMap::new(),
    };
    for (k, v) in overrides {
        merged.insert(k.clone(), v.clone());
    }
    let mut yaml = String::new();
    for (k, v) in &merged {
        let encoded = serde_json::to_string(v).map_err(|e| PromotionError::Io(e.to_string()))?;
        yaml.push_str(&format!("{k}: {encoded}\n"));
    }
    std::fs::write(&path, yaml).map_err(|e| PromotionError::Io(e.to_string()))
}

/// Computes lowercase hex SHA-256 of `bytes`.
fn sha256_hex(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

/// Serializes `value` as YAML to `path`, creating parent folders as needed.
fn write_yaml<T: Serialize>(path: &Path, value: &T) -> Result<(), PromotionError> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).map_err(|e| PromotionError::Io(e.to_string()))?;
    }
    let yaml = serde_saphyr::to_string(value).map_err(|e| PromotionError::Io(e.to_string()))?;
    std::fs::write(path, yaml).map_err(|e| PromotionError::Io(e.to_string()))
}
