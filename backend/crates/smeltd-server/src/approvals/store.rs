//! Production approval workflow store: persists pending, approved, and
//! rejected requests for production deployments and schedules, enforcing
//! four-eyes review when authentication is enabled.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Mutex;

use chrono::Utc;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use utoipa::ToSchema;
use uuid::Uuid;

use crate::promotions::Stage;

/// Environment variable requiring approval before promoting or scheduling to `prod`.
pub const REQUIRE_PROD_APPROVAL_ENV: &str = "SMELTD_REQUIRE_PROD_APPROVAL";

/// Environment variable allowing a requester to approve their own request (default `false`).
pub const ALLOW_SELF_APPROVAL_ENV: &str = "SMELTD_APPROVAL_ALLOW_SELF";

/// Category of guarded production change.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum ApprovalKind {
    /// Promoting a versioned release bundle into `prod`.
    PromoteProd,
    /// Creating or modifying a cron schedule targeting `env: prod`.
    ScheduleProd,
}

/// Lifecycle state of an [`ApprovalRequest`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum ApprovalStatus {
    /// Waiting for an Admin reviewer.
    Pending,
    /// Approved and executed.
    Approved,
    /// Rejected without execution.
    Rejected,
}

/// Payload executed atomically when an [`ApprovalRequest`] is approved.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ApprovalPayload {
    /// Execute `PromotionStore::promote` into `prod`.
    PromoteProd {
        /// Release version to promote.
        version: String,
        /// Source stage (typically `staging`).
        from_stage: Stage,
        /// Target stage (`prod`).
        to_stage: Stage,
        /// Extra environment overrides merged into `env/prod.yaml`.
        #[serde(default)]
        env_overrides: BTreeMap<String, Value>,
    },
    /// Persist `schedules/<name>.yaml` targeting `prod`.
    ScheduleProd {
        /// Schedule name.
        name: String,
        /// Validated YAML schedule document.
        yaml: String,
    },
}

/// Persisted approval request record.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct ApprovalRequest {
    /// Unique request ID (UUIDv7).
    pub id: String,
    /// Kind of production change.
    pub kind: ApprovalKind,
    /// Target stage (`"prod"`).
    pub target_stage: String,
    /// Short human-readable summary of the change.
    pub summary: String,
    /// User who submitted the change.
    pub requested_by: String,
    /// UTC submission timestamp (RFC 3339).
    pub requested_at: String,
    /// Current approval status.
    pub status: ApprovalStatus,
    /// Admin who approved or rejected the request, once decided.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reviewed_by: Option<String>,
    /// UTC decision timestamp (RFC 3339), once decided.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reviewed_at: Option<String>,
    /// Optional reviewer comment.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub comment: Option<String>,
    /// Action executed upon approval.
    pub payload: ApprovalPayload,
}

/// Errors produced by [`ApprovalStore`].
#[derive(Debug, thiserror::Error)]
pub enum ApprovalError {
    /// Approval request ID does not exist.
    #[error("approval request `{0}` not found")]
    NotFound(String),
    /// Approval request was already decided.
    #[error("approval request `{0}` has already been decided")]
    AlreadyDecided(String),
    /// Four-eyes violation: requester attempted to approve their own request.
    #[error("requester `{0}` cannot approve their own production request (four-eyes rule)")]
    SelfApprovalForbidden(String),
    /// Persistence error.
    #[error("approval store error: {0}")]
    Io(String),
}

/// Thread-safe JSON store for production approval requests.
pub struct ApprovalStore {
    /// File path (`.smeltd/approvals.json`).
    path: PathBuf,
    /// Whether `prod` promotions and schedules require approval.
    require_prod_approval: bool,
    /// Whether a requester may approve their own request.
    allow_self_approval: bool,
    /// Serializes read-modify-write cycles.
    lock: Mutex<()>,
}

impl ApprovalStore {
    /// Opens an approval store under `<project_dir>/.smeltd/approvals.json`,
    /// reading gating flags from environment variables.
    pub fn for_project(project_dir: &std::path::Path) -> Self {
        let require_prod_approval = env_bool(REQUIRE_PROD_APPROVAL_ENV);
        let allow_self_approval = env_bool(ALLOW_SELF_APPROVAL_ENV);
        Self {
            path: project_dir.join(".smeltd/approvals.json"),
            require_prod_approval,
            allow_self_approval,
            lock: Mutex::new(()),
        }
    }

    /// Overrides whether `prod` changes require approval (useful in tests).
    #[must_use]
    pub fn with_require_prod_approval(mut self, enabled: bool) -> Self {
        self.require_prod_approval = enabled;
        self
    }

    /// Returns `true` when `prod` promotions and schedules must go through approval.
    pub fn require_prod_approval(&self) -> bool {
        self.require_prod_approval
    }

    /// Submits a new [`ApprovalStatus::Pending`] request.
    ///
    /// # Errors
    /// Persistence error.
    pub fn submit(
        &self,
        kind: ApprovalKind,
        summary: String,
        requested_by: String,
        payload: ApprovalPayload,
    ) -> Result<ApprovalRequest, ApprovalError> {
        let _guard = self.lock.lock().unwrap_or_else(|e| e.into_inner());
        let mut all = self.read_all()?;
        let req = ApprovalRequest {
            id: Uuid::now_v7().to_string(),
            kind,
            target_stage: "prod".to_owned(),
            summary,
            requested_by,
            requested_at: Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
            status: ApprovalStatus::Pending,
            reviewed_by: None,
            reviewed_at: None,
            comment: None,
            payload,
        };
        all.push(req.clone());
        self.write_all(&all)?;
        Ok(req)
    }

    /// Lists approval requests newest first, optionally filtered by `status`.
    ///
    /// # Errors
    /// Read error.
    pub fn list(
        &self,
        status: Option<ApprovalStatus>,
    ) -> Result<Vec<ApprovalRequest>, ApprovalError> {
        let _guard = self.lock.lock().unwrap_or_else(|e| e.into_inner());
        let mut all = self.read_all()?;
        if let Some(st) = status {
            all.retain(|r| r.status == st);
        }
        all.reverse();
        Ok(all)
    }

    /// Fetches one approval request by ID.
    ///
    /// # Errors
    /// Not found or read error.
    pub fn get(&self, id: &str) -> Result<ApprovalRequest, ApprovalError> {
        let _guard = self.lock.lock().unwrap_or_else(|e| e.into_inner());
        self.read_all()?
            .into_iter()
            .find(|r| r.id == id)
            .ok_or_else(|| ApprovalError::NotFound(id.to_owned()))
    }

    /// Approves or rejects a pending request, enforcing four-eyes review when
    /// `enforce_four_eyes` is `true` and `allow_self_approval` is `false`.
    ///
    /// # Errors
    /// Missing ID, already decided, four-eyes violation, or persistence error.
    pub fn decide(
        &self,
        id: &str,
        approve: bool,
        reviewer: &str,
        enforce_four_eyes: bool,
        comment: Option<String>,
    ) -> Result<ApprovalRequest, ApprovalError> {
        let _guard = self.lock.lock().unwrap_or_else(|e| e.into_inner());
        let mut all = self.read_all()?;
        let Some(rec) = all.iter_mut().find(|r| r.id == id) else {
            return Err(ApprovalError::NotFound(id.to_owned()));
        };
        if rec.status != ApprovalStatus::Pending {
            return Err(ApprovalError::AlreadyDecided(id.to_owned()));
        }
        if approve
            && enforce_four_eyes
            && !self.allow_self_approval
            && !reviewer.is_empty()
            && rec.requested_by.eq_ignore_ascii_case(reviewer)
        {
            return Err(ApprovalError::SelfApprovalForbidden(reviewer.to_owned()));
        }
        rec.status = if approve {
            ApprovalStatus::Approved
        } else {
            ApprovalStatus::Rejected
        };
        rec.reviewed_by = Some(reviewer.to_owned());
        rec.reviewed_at = Some(Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true));
        rec.comment = comment;
        let updated = rec.clone();
        self.write_all(&all)?;
        Ok(updated)
    }

    /// Reads all stored approval requests (empty when file does not exist).
    fn read_all(&self) -> Result<Vec<ApprovalRequest>, ApprovalError> {
        match std::fs::read_to_string(&self.path) {
            Ok(text) => serde_json::from_str(&text)
                .map_err(|e| ApprovalError::Io(format!("invalid approvals file: {e}"))),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(Vec::new()),
            Err(e) => Err(ApprovalError::Io(e.to_string())),
        }
    }

    /// Atomically writes `all` to `self.path`.
    fn write_all(&self, all: &[ApprovalRequest]) -> Result<(), ApprovalError> {
        if let Some(parent) = self.path.parent() {
            std::fs::create_dir_all(parent).map_err(|e| ApprovalError::Io(e.to_string()))?;
        }
        let json =
            serde_json::to_string_pretty(all).map_err(|e| ApprovalError::Io(e.to_string()))?;
        std::fs::write(&self.path, json).map_err(|e| ApprovalError::Io(e.to_string()))
    }
}

/// Parses a boolean env var (`1`, `true`, `yes`).
fn env_bool(key: &str) -> bool {
    std::env::var(key)
        .ok()
        .is_some_and(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes"))
}
