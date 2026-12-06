//! Alerting rules engine and persistence: evaluates finished runs against
//! duration, zero-records, error-rate, and failure rules with cooldown
//! suppression and optional webhook delivery.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use chrono::Utc;
use globset::Glob;
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;
use uuid::Uuid;

use crate::runs::{Detail, OnFinish};

/// Maximum alert events retained in `.smeltd/alert-events.json`.
const MAX_EVENTS: usize = 500;

/// Condition that triggers an [`AlertRule`] when a run finishes.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum AlertCondition {
    /// Fires when the run's wall duration exceeds `threshold_ms` milliseconds.
    DurationMsGt {
        /// Duration threshold in milliseconds.
        threshold_ms: u64,
    },
    /// Fires when a succeeded run produced zero total output records.
    RecordsOutEqZero,
    /// Fires when `records_error / (records_out + records_error)` exceeds `threshold` (`0.0..=1.0`).
    ErrorRateGt {
        /// Error rate fraction in `0.0..=1.0`.
        threshold: f64,
    },
    /// Fires when the run ended in `failed` or `error`.
    RunFailed,
}

/// Configured alerting rule stored in `.smeltd/alerts.json`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct AlertRule {
    /// Unique rule ID (UUIDv7).
    pub id: String,
    /// Human-readable rule name.
    pub name: String,
    /// Whether this rule is actively evaluated.
    #[serde(default = "yes")]
    pub enabled: bool,
    /// Optional glob matching definition name or path (e.g. `prod/**` or `orders_*`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub definition_glob: Option<String>,
    /// Trigger condition.
    pub condition: AlertCondition,
    /// Minimum seconds between consecutive firings of this rule (default 0).
    #[serde(default)]
    pub cooldown_secs: u64,
    /// Optional HTTP webhook URL notified when this rule fires.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub webhook_url: Option<String>,
}

/// Input payload for creating or updating an [`AlertRule`].
#[derive(Debug, Clone, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct UpsertAlertRule {
    /// Human-readable rule name.
    pub name: String,
    /// Whether this rule is active (default `true`).
    #[serde(default = "yes")]
    pub enabled: bool,
    /// Optional glob matching definition name or path.
    #[serde(default)]
    pub definition_glob: Option<String>,
    /// Trigger condition.
    pub condition: AlertCondition,
    /// Cooldown in seconds between firings (default `0`).
    #[serde(default)]
    pub cooldown_secs: u64,
    /// Optional webhook URL notified when triggered.
    #[serde(default)]
    pub webhook_url: Option<String>,
}

/// One triggered alert event stored in `.smeltd/alert-events.json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct AlertEvent {
    /// Unique event ID (UUIDv7).
    pub id: String,
    /// ID of the rule that fired.
    pub rule_id: String,
    /// Name of the rule that fired.
    pub rule_name: String,
    /// ID of the run that triggered the alert.
    pub run_id: String,
    /// Definition name of the run.
    pub definition_name: String,
    /// UTC timestamp when the alert fired (RFC 3339).
    pub triggered_at: String,
    /// Human-readable explanation of why the alert fired.
    pub message: String,
}

/// Errors produced by [`AlertStore`].
#[derive(Debug, thiserror::Error)]
pub enum AlertError {
    /// Validation error on rule input.
    #[error("{0}")]
    Invalid(String),
    /// Rule ID not found.
    #[error("alert rule `{0}` not found")]
    NotFound(String),
    /// Filesystem persistence error.
    #[error("alert store error: {0}")]
    Io(String),
}

/// Default `true` for serde.
const fn yes() -> bool {
    true
}

/// Thread-safe store and evaluator for alerting rules.
pub struct AlertStore {
    /// Path to `.smeltd/alerts.json`.
    rules_path: PathBuf,
    /// Path to `.smeltd/alert-events.json`.
    events_path: PathBuf,
    /// Last firing time per rule ID for cooldown suppression.
    last_fired: Mutex<HashMap<String, Instant>>,
    /// Serializes JSON file read/write cycles.
    lock: Mutex<()>,
    /// Async HTTP client for webhook delivery.
    http: reqwest::Client,
}

impl AlertStore {
    /// Opens an [`AlertStore`] under `<project_dir>/.smeltd/`.
    pub fn for_project(project_dir: &Path) -> Self {
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(10))
            .build()
            .unwrap_or_else(|_| reqwest::Client::new());
        Self {
            rules_path: project_dir.join(".smeltd/alerts.json"),
            events_path: project_dir.join(".smeltd/alert-events.json"),
            last_fired: Mutex::new(HashMap::new()),
            lock: Mutex::new(()),
            http,
        }
    }

    /// Returns an [`OnFinish`] hook that evaluates every finished run against
    /// all enabled alert rules and dispatches any configured webhooks.
    pub fn hook(self: &Arc<Self>) -> OnFinish {
        let me = Arc::clone(self);
        Arc::new(move |detail: &Detail| {
            let fired = me.evaluate(detail);
            if fired.is_empty() {
                return;
            }
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                for (event, webhook) in fired {
                    if let Some(url) = webhook {
                        let http = me.http.clone();
                        handle.spawn(async move {
                            if let Err(e) = http.post(&url).json(&event).send().await {
                                tracing::warn!(
                                    rule = %event.rule_name,
                                    error = %e,
                                    "alert webhook delivery failed"
                                );
                            }
                        });
                    }
                }
            }
        })
    }

    /// Evaluates `detail` against all enabled rules, persisting any triggered
    /// [`AlertEvent`]s and returning `(event, webhook_url)` pairs.
    pub fn evaluate(&self, detail: &Detail) -> Vec<(AlertEvent, Option<String>)> {
        let Ok(rules) = self.list_rules() else {
            return Vec::new();
        };
        let now = Instant::now();
        let mut fired = Vec::new();
        let mut new_events = Vec::new();

        for rule in rules {
            if !rule.enabled || !matches_glob(rule.definition_glob.as_deref(), detail) {
                continue;
            }
            let Some(message) = check_condition(&rule.condition, detail) else {
                continue;
            };
            if rule.cooldown_secs > 0 {
                let mut cd = self.last_fired.lock().unwrap_or_else(|e| e.into_inner());
                if let Some(&prev) = cd.get(&rule.id)
                    && now.duration_since(prev) < Duration::from_secs(rule.cooldown_secs)
                {
                    continue;
                }
                cd.insert(rule.id.clone(), now);
            }
            let ev = AlertEvent {
                id: Uuid::now_v7().to_string(),
                rule_id: rule.id.clone(),
                rule_name: rule.name.clone(),
                run_id: detail.summary.run_id.clone(),
                definition_name: detail.summary.name.clone(),
                triggered_at: Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
                message,
            };
            new_events.push(ev.clone());
            fired.push((ev, rule.webhook_url));
        }

        if !new_events.is_empty() {
            let _ = self.append_events(new_events);
        }
        fired
    }

    /// Lists all configured alert rules.
    ///
    /// # Errors
    /// Read error.
    pub fn list_rules(&self) -> Result<Vec<AlertRule>, AlertError> {
        let _guard = self.lock.lock().unwrap_or_else(|e| e.into_inner());
        read_json(&self.rules_path)
    }

    /// Creates a new alert rule.
    ///
    /// # Errors
    /// Validation error or write failure.
    pub fn create_rule(&self, input: UpsertAlertRule) -> Result<AlertRule, AlertError> {
        validate_input(&input)?;
        let _guard = self.lock.lock().unwrap_or_else(|e| e.into_inner());
        let mut rules: Vec<AlertRule> = read_json(&self.rules_path)?;
        let rule = AlertRule {
            id: Uuid::now_v7().to_string(),
            name: input.name.trim().to_owned(),
            enabled: input.enabled,
            definition_glob: input.definition_glob,
            condition: input.condition,
            cooldown_secs: input.cooldown_secs,
            webhook_url: input.webhook_url,
        };
        rules.push(rule.clone());
        write_json(&self.rules_path, &rules)?;
        Ok(rule)
    }

    /// Replaces an existing alert rule by ID.
    ///
    /// # Errors
    /// Validation error, not found, or write failure.
    pub fn update_rule(&self, id: &str, input: UpsertAlertRule) -> Result<AlertRule, AlertError> {
        validate_input(&input)?;
        let _guard = self.lock.lock().unwrap_or_else(|e| e.into_inner());
        let mut rules: Vec<AlertRule> = read_json(&self.rules_path)?;
        let Some(existing) = rules.iter_mut().find(|r| r.id == id) else {
            return Err(AlertError::NotFound(id.to_owned()));
        };
        existing.name = input.name.trim().to_owned();
        existing.enabled = input.enabled;
        existing.definition_glob = input.definition_glob;
        existing.condition = input.condition;
        existing.cooldown_secs = input.cooldown_secs;
        existing.webhook_url = input.webhook_url;
        let updated = existing.clone();
        write_json(&self.rules_path, &rules)?;
        Ok(updated)
    }

    /// Deletes an alert rule by ID.
    ///
    /// # Errors
    /// Not found or write failure.
    pub fn delete_rule(&self, id: &str) -> Result<(), AlertError> {
        let _guard = self.lock.lock().unwrap_or_else(|e| e.into_inner());
        let mut rules: Vec<AlertRule> = read_json(&self.rules_path)?;
        let before = rules.len();
        rules.retain(|r| r.id != id);
        if rules.len() == before {
            return Err(AlertError::NotFound(id.to_owned()));
        }
        write_json(&self.rules_path, &rules)
    }

    /// Lists recent triggered alert events newest first (capped by `limit`).
    ///
    /// # Errors
    /// Read failure.
    pub fn list_events(&self, limit: usize) -> Result<Vec<AlertEvent>, AlertError> {
        let _guard = self.lock.lock().unwrap_or_else(|e| e.into_inner());
        let mut events: Vec<AlertEvent> = read_json(&self.events_path)?;
        events.reverse();
        events.truncate(limit.min(MAX_EVENTS));
        Ok(events)
    }

    /// Appends `added` events to `.smeltd/alert-events.json`, keeping the last [`MAX_EVENTS`].
    fn append_events(&self, added: Vec<AlertEvent>) -> Result<(), AlertError> {
        let _guard = self.lock.lock().unwrap_or_else(|e| e.into_inner());
        let mut all: Vec<AlertEvent> = read_json(&self.events_path)?;
        all.extend(added);
        if all.len() > MAX_EVENTS {
            let drop = all.len() - MAX_EVENTS;
            all.drain(0..drop);
        }
        write_json(&self.events_path, &all)
    }
}

/// Validates rule input fields.
fn validate_input(input: &UpsertAlertRule) -> Result<(), AlertError> {
    if input.name.trim().is_empty() {
        return Err(AlertError::Invalid(
            "Alert rule name must not be empty.".into(),
        ));
    }
    if let Some(pat) = &input.definition_glob {
        Glob::new(pat)
            .map_err(|e| AlertError::Invalid(format!("Invalid definition_glob `{pat}`: {e}")))?;
    }
    if let AlertCondition::ErrorRateGt { threshold } = input.condition
        && !(0.0..=1.0).contains(&threshold)
    {
        return Err(AlertError::Invalid(
            "error_rate_gt threshold must be between 0.0 and 1.0.".into(),
        ));
    }
    Ok(())
}

/// Checks if `detail`'s name or path matches `glob` (when set).
fn matches_glob(glob: Option<&str>, detail: &Detail) -> bool {
    let Some(pat) = glob else {
        return true;
    };
    let Ok(matcher) = Glob::new(pat).map(|g| g.compile_matcher()) else {
        return false;
    };
    matcher.is_match(&detail.summary.name)
        || detail
            .summary
            .path
            .as_deref()
            .is_some_and(|p| matcher.is_match(p))
}

/// Evaluates `cond` against `detail`, returning a human-readable message when triggered.
fn check_condition(cond: &AlertCondition, detail: &Detail) -> Option<String> {
    match cond {
        AlertCondition::DurationMsGt { threshold_ms } => {
            let dur = detail.summary.duration_ms?;
            (dur > *threshold_ms).then(|| {
                format!(
                    "Run \"{}\" took {dur} ms (threshold > {threshold_ms} ms).",
                    detail.summary.name
                )
            })
        }
        AlertCondition::RecordsOutEqZero => {
            if detail.summary.status != "succeeded" {
                return None;
            }
            let total_out: u64 = detail.steps.iter().map(|s| s.records_out).sum();
            (total_out == 0).then(|| {
                format!(
                    "Run \"{}\" succeeded with 0 output records.",
                    detail.summary.name
                )
            })
        }
        AlertCondition::ErrorRateGt { threshold } => {
            let total_out: u64 = detail.steps.iter().map(|s| s.records_out).sum();
            let total_err: u64 = detail.steps.iter().map(|s| s.records_error).sum();
            let denom = total_out + total_err;
            if denom == 0 {
                return None;
            }
            let rate = total_err as f64 / denom as f64;
            (rate > *threshold).then(|| {
                format!(
                    "Run \"{}\" error rate {:.1}% exceeded {:.1}% ({total_err}/{denom}).",
                    detail.summary.name,
                    rate * 100.0,
                    threshold * 100.0
                )
            })
        }
        AlertCondition::RunFailed => matches!(detail.summary.status.as_str(), "failed" | "error")
            .then(|| {
                format!(
                    "Run \"{}\" ended with status `{}`.",
                    detail.summary.name, detail.summary.status
                )
            }),
    }
}

/// Reads a JSON vec from `path`, returning empty vec if missing.
fn read_json<T: for<'de> Deserialize<'de>>(path: &Path) -> Result<Vec<T>, AlertError> {
    match std::fs::read_to_string(path) {
        Ok(text) => serde_json::from_str(&text)
            .map_err(|e| AlertError::Io(format!("invalid JSON in {}: {e}", path.display()))),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(Vec::new()),
        Err(e) => Err(AlertError::Io(e.to_string())),
    }
}

/// Writes `items` as pretty JSON to `path`, creating parent folders as needed.
fn write_json<T: Serialize>(path: &Path, items: &[T]) -> Result<(), AlertError> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).map_err(|e| AlertError::Io(e.to_string()))?;
    }
    let json = serde_json::to_string_pretty(items).map_err(|e| AlertError::Io(e.to_string()))?;
    std::fs::write(path, json).map_err(|e| AlertError::Io(e.to_string()))
}
