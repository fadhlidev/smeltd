//! Append-only JSONL audit log store with filtering, CSV/JSONL export, and
//! size-based rotation.

use std::fs::{self, OpenOptions};
use std::io::{BufRead as _, BufReader, Write as _};
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use utoipa::{IntoParams, ToSchema};
use uuid::Uuid;

/// Default maximum audit log file size before rotating to `.1` (10 MiB).
pub const DEFAULT_MAX_BYTES: u64 = 10 * 1024 * 1024;

/// Default page limit for `GET /api/v1/audit`.
const DEFAULT_LIMIT: usize = 100;

/// Maximum page limit for `GET /api/v1/audit`.
const MAX_LIMIT: usize = 1000;

/// Outcome of an audited action.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum AuditOutcome {
    /// Request succeeded (2xx / 3xx).
    Allowed,
    /// Request rejected by authentication or authorization (401 / 403).
    Denied,
    /// Request failed with another client or server error.
    Error,
}

/// A single immutable audit log entry. Never holds passwords, tokens, or
/// secret values.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct AuditEvent {
    /// Time-ordered unique event ID (UUIDv7).
    pub id: String,
    /// UTC timestamp in RFC 3339 format.
    pub timestamp: String,
    /// Optional workspace/tenant identifier.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tenant: Option<String>,
    /// Authenticated username, or `"anonymous"` / `"open"`.
    pub actor: String,
    /// How the caller authenticated (`open`, `session`, `token`, `oidc`, `ldap`, `anonymous`).
    pub auth_via: String,
    /// Semantic action name (e.g. `"file.write"`, `"run.start"`, `"secret.set"`, `"auth.login"`).
    pub action: String,
    /// Target resource path or identifier.
    pub resource: String,
    /// Whether the action was allowed, denied, or errored.
    pub outcome: AuditOutcome,
    /// HTTP status code returned by the server.
    pub status_code: u16,
    /// Optional non-sensitive detail (e.g. HTTP method).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
}

impl AuditEvent {
    /// Constructs a new [`AuditEvent`] stamped with the current UTC time and UUIDv7.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        tenant: Option<String>,
        actor: String,
        auth_via: String,
        action: String,
        resource: String,
        outcome: AuditOutcome,
        status_code: u16,
        detail: Option<String>,
    ) -> Self {
        Self {
            id: Uuid::now_v7().to_string(),
            timestamp: Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
            tenant,
            actor,
            auth_via,
            action,
            resource,
            outcome,
            status_code,
            detail,
        }
    }
}

/// Query filters for listing or exporting audit events.
#[derive(Debug, Default, Clone, Deserialize, IntoParams)]
pub struct AuditFilter {
    /// Filter by exact actor name.
    #[serde(default)]
    pub actor: Option<String>,
    /// Filter by action prefix (e.g. `"secret."` or `"file.write"`).
    #[serde(default)]
    pub action: Option<String>,
    /// Filter by resource substring.
    #[serde(default)]
    pub resource: Option<String>,
    /// Filter by exact tenant ID.
    #[serde(default)]
    pub tenant: Option<String>,
    /// Inclusive lower bound timestamp (RFC 3339).
    #[serde(default)]
    pub from: Option<String>,
    /// Inclusive upper bound timestamp (RFC 3339).
    #[serde(default)]
    pub to: Option<String>,
    /// Maximum number of events returned (default 100, max 1000).
    #[serde(default)]
    pub limit: Option<usize>,
    /// Number of matching events to skip (newest first).
    #[serde(default)]
    pub offset: Option<usize>,
}

impl AuditFilter {
    /// Returns whether `ev` satisfies every set predicate in `self`.
    pub fn matches(&self, ev: &AuditEvent) -> bool {
        if let Some(actor) = &self.actor
            && &ev.actor != actor
        {
            return false;
        }
        if let Some(action) = &self.action
            && !ev.action.starts_with(action.as_str())
        {
            return false;
        }
        if let Some(resource) = &self.resource
            && !ev.resource.contains(resource.as_str())
        {
            return false;
        }
        if let Some(tenant) = &self.tenant
            && ev.tenant.as_deref() != Some(tenant.as_str())
        {
            return false;
        }
        if let Some(from) = self
            .from
            .as_deref()
            .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
            && let Ok(ts) = DateTime::parse_from_rfc3339(&ev.timestamp)
            && ts < from
        {
            return false;
        }
        if let Some(to) = self
            .to
            .as_deref()
            .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
            && let Ok(ts) = DateTime::parse_from_rfc3339(&ev.timestamp)
            && ts > to
        {
            return false;
        }
        true
    }
}

/// Paginated audit log query response.
#[derive(Debug, Serialize, ToSchema)]
pub struct AuditPage {
    /// Matching events ordered newest first.
    pub events: Vec<AuditEvent>,
    /// Total matching events before pagination.
    pub total: usize,
}

/// Thread-safe append-only JSONL audit log with size-based rotation.
pub struct AuditLog {
    /// Path to the active JSONL audit file.
    path: PathBuf,
    /// Rotation threshold in bytes (0 disables rotation).
    max_bytes: u64,
    /// Serializes writes and rotations.
    lock: Mutex<()>,
}

impl AuditLog {
    /// Opens an audit log at `path` with [`DEFAULT_MAX_BYTES`] rotation.
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self {
            path: path.into(),
            max_bytes: DEFAULT_MAX_BYTES,
            lock: Mutex::new(()),
        }
    }

    /// Default audit file path for `project_dir`: `<project_dir>/.smeltd/audit.jsonl`,
    /// overridable via `SMELTD_AUDIT_FILE`.
    pub fn for_project(project_dir: &Path) -> Self {
        let path = std::env::var("SMELTD_AUDIT_FILE")
            .ok()
            .filter(|v| !v.trim().is_empty())
            .map_or_else(|| project_dir.join(".smeltd/audit.jsonl"), PathBuf::from);
        let max_bytes = std::env::var("SMELTD_AUDIT_MAX_BYTES")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(DEFAULT_MAX_BYTES);
        Self {
            path,
            max_bytes,
            lock: Mutex::new(()),
        }
    }

    /// Sets the rotation threshold in bytes (used by tests).
    #[must_use]
    pub fn with_max_bytes(mut self, max_bytes: u64) -> Self {
        self.max_bytes = max_bytes;
        self
    }

    /// Path of the active audit file.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Appends `event` to the JSONL file, rotating to `<path>.1` when the file
    /// exceeds `max_bytes`. Errors are logged via `tracing::warn!` so an audit
    /// disk glitch does not panic the server.
    pub fn record(&self, event: &AuditEvent) {
        if let Err(e) = self.try_record(event) {
            tracing::warn!(error = %e, path = %self.path.display(), "failed to write audit event");
        }
    }

    /// Fallible version of [`Self::record`].
    ///
    /// # Errors
    /// Directory creation, serialization, rotation, or file write failure.
    pub fn try_record(&self, event: &AuditEvent) -> Result<(), std::io::Error> {
        let _guard = self.lock.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(parent) = self.path.parent() {
            fs::create_dir_all(parent)?;
        }
        if self.max_bytes > 0
            && let Ok(meta) = fs::metadata(&self.path)
            && meta.len() >= self.max_bytes
        {
            let rotated = rotated_path(&self.path);
            let _ = fs::rename(&self.path, rotated);
        }
        let mut line = serde_json::to_string(event)
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
        line.push('\n');
        let mut file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.path)?;
        file.write_all(line.as_bytes())?;
        file.flush()
    }

    /// Queries matching events ordered newest first, returning `(page, total)`.
    ///
    /// # Errors
    /// Reading the audit file fails (a missing file returns an empty page).
    pub fn query(&self, filter: &AuditFilter) -> Result<AuditPage, std::io::Error> {
        let mut all = self.read_matching(filter)?;
        all.reverse();
        let total = all.len();
        let offset = filter.offset.unwrap_or(0);
        let limit = filter.limit.unwrap_or(DEFAULT_LIMIT).min(MAX_LIMIT);
        let events = all.into_iter().skip(offset).take(limit).collect();
        Ok(AuditPage { events, total })
    }

    /// Exports all matching events as newline-delimited JSON (oldest to newest).
    ///
    /// # Errors
    /// Reading the audit file fails.
    pub fn export_jsonl(&self, filter: &AuditFilter) -> Result<String, std::io::Error> {
        let events = self.read_matching(filter)?;
        let mut out = String::new();
        for ev in events {
            if let Ok(line) = serde_json::to_string(&ev) {
                out.push_str(&line);
                out.push('\n');
            }
        }
        Ok(out)
    }

    /// Exports all matching events as RFC 4180 CSV (oldest to newest).
    ///
    /// # Errors
    /// Reading the audit file fails.
    pub fn export_csv(&self, filter: &AuditFilter) -> Result<String, std::io::Error> {
        let events = self.read_matching(filter)?;
        let mut out = String::from(
            "id,timestamp,tenant,actor,auth_via,action,resource,outcome,status_code,detail\n",
        );
        for ev in events {
            let outcome = match ev.outcome {
                AuditOutcome::Allowed => "allowed",
                AuditOutcome::Denied => "denied",
                AuditOutcome::Error => "error",
            };
            let fields = [
                ev.id.as_str(),
                ev.timestamp.as_str(),
                ev.tenant.as_deref().unwrap_or(""),
                ev.actor.as_str(),
                ev.auth_via.as_str(),
                ev.action.as_str(),
                ev.resource.as_str(),
                outcome,
                &ev.status_code.to_string(),
                ev.detail.as_deref().unwrap_or(""),
            ];
            for (i, cell) in fields.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                push_csv_cell(&mut out, cell);
            }
            out.push('\n');
        }
        Ok(out)
    }

    /// Reads all matching events from the rotated archive (if present) and the
    /// active audit file, oldest first.
    fn read_matching(&self, filter: &AuditFilter) -> Result<Vec<AuditEvent>, std::io::Error> {
        let _guard = self.lock.lock().unwrap_or_else(|e| e.into_inner());
        let mut out = Vec::new();
        for p in [rotated_path(&self.path), self.path.clone()] {
            let file = match fs::File::open(&p) {
                Ok(f) => f,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                Err(e) => return Err(e),
            };
            for line in BufReader::new(file).lines() {
                let line = line?;
                if line.trim().is_empty() {
                    continue;
                }
                if let Ok(ev) = serde_json::from_str::<AuditEvent>(&line)
                    && filter.matches(&ev)
                {
                    out.push(ev);
                }
            }
        }
        Ok(out)
    }
}

/// Returns `<path>.1` for size-based rotation.
fn rotated_path(path: &Path) -> PathBuf {
    let mut os = path.as_os_str().to_os_string();
    os.push(".1");
    PathBuf::from(os)
}

/// Appends one RFC 4180 CSV cell, quoting when it contains `,`, `"`, or newlines.
fn push_csv_cell(out: &mut String, cell: &str) {
    if cell.contains([',', '"', '\n', '\r']) {
        out.push('"');
        for ch in cell.chars() {
            if ch == '"' {
                out.push('"');
            }
            out.push(ch);
        }
        out.push('"');
    } else {
        out.push_str(cell);
    }
}
