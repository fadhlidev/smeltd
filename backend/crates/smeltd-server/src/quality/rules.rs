//! Reusable data quality rules store (`.smeltd/quality-rules.json`),
//! evaluator over Arrow [`RecordBatch`]es, and evaluation report history
//! (`.smeltd/quality-reports.json`).

use std::collections::{BTreeMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::{Mutex, PoisonError};

use arrow_array::RecordBatch;
use arrow_cast::display::ArrayFormatter;
use regex::Regex;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use utoipa::ToSchema;

use super::profile::collect_numeric_values;

/// Maximum persisted quality evaluation reports kept on disk.
const MAX_REPORTS: usize = 100;
/// Maximum sample violating values recorded per rule result.
const MAX_SAMPLE_FAILURES: usize = 5;

/// Reusable data quality assertion kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum QualityRuleKind {
    /// Column must contain no null values.
    NotNull,
    /// Column non-null values must all be unique.
    Unique,
    /// Numeric column values must be `>= value`.
    MinValue,
    /// Numeric column values must be `<= value`.
    MaxValue,
    /// Formatted column values must match regex `value`.
    RegexMatch,
    /// Formatted column values must belong to the JSON array `value`.
    AllowedValues,
    /// Total row count must be `>= value`.
    RowCountMin,
    /// Total row count must be `<= value`.
    RowCountMax,
}

/// One reusable data quality rule persisted in `.smeltd/quality-rules.json`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct QualityRule {
    /// Unique lowercase rule ID.
    pub id: String,
    /// Human-readable rule name.
    pub name: String,
    /// Assertion kind.
    pub kind: QualityRuleKind,
    /// Target column name (required for column-level rules, omitted for row-count rules).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub column: Option<String>,
    /// Threshold, regex string, or allowed-values list depending on `kind`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value: Option<Value>,
    /// Optional human-readable description.
    #[serde(default)]
    pub description: String,
}

/// Outcome of evaluating one [`QualityRule`] against a dataset.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct RuleResult {
    /// Rule ID.
    pub rule_id: String,
    /// Rule display name.
    pub rule_name: String,
    /// Assertion kind.
    pub kind: QualityRuleKind,
    /// Target column, if applicable.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub column: Option<String>,
    /// Whether the rule passed with zero violations.
    pub passed: bool,
    /// Number of violating rows (or 1 for row-count / missing-column failures).
    pub violations: u64,
    /// Concise summary of the evaluation outcome.
    pub message: String,
    /// Up to 5 sample violating values.
    #[serde(default)]
    pub sample_failures: Vec<String>,
}

/// Full persisted data quality evaluation report.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct QualityReport {
    /// Unique report ID (UUID v7).
    pub id: String,
    /// Evaluated pipeline path, if loaded from project files.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pipeline_path: Option<String>,
    /// Evaluated node ID.
    pub node: String,
    /// RFC 3339 UTC timestamp of evaluation.
    pub evaluated_at: String,
    /// Total sampled rows evaluated.
    pub total_rows: u64,
    /// `true` iff every evaluated rule passed.
    pub passed: bool,
    /// Count of rules that passed.
    pub passed_rules: usize,
    /// Count of rules that failed.
    pub failed_rules: usize,
    /// Per-rule evaluation results.
    pub results: Vec<RuleResult>,
}

/// Request body for `POST /api/v1/quality/evaluate`.
#[derive(Debug, Clone, Default, Deserialize, ToSchema)]
pub struct EvaluateQualityRequest {
    /// Project-relative pipeline file (`*.pipeline.yaml`).
    #[serde(default)]
    pub pipeline_path: Option<String>,
    /// Inline YAML pipeline definition.
    #[serde(default)]
    pub definition: Option<String>,
    /// Target node ID to evaluate (defaults to the pipeline's last node).
    #[serde(default)]
    pub node: Option<String>,
    /// Specific rule IDs to evaluate (empty = evaluate all saved rules).
    #[serde(default)]
    pub rule_ids: Vec<String>,
    /// Maximum rows to sample (default `10_000`).
    #[serde(default)]
    pub limit: Option<usize>,
    /// Optional environment name.
    #[serde(default)]
    pub env: Option<String>,
    /// Optional run parameters.
    #[serde(default)]
    #[schema(value_type = Object)]
    pub params: BTreeMap<String, Value>,
}

/// Errors produced by [`QualityStore`].
#[derive(Debug, thiserror::Error)]
pub enum QualityError {
    /// Invalid rule definition.
    #[error("{0}")]
    Invalid(String),
    /// Rule ID not found.
    #[error("quality rule `{0}` not found")]
    NotFound(String),
    /// Filesystem persistence error.
    #[error("quality store error: {0}")]
    Io(String),
}

/// Thread-safe JSON store for reusable quality rules and evaluation reports.
pub struct QualityStore {
    /// Path to `.smeltd/quality-rules.json`.
    rules_path: PathBuf,
    /// Path to `.smeltd/quality-reports.json`.
    reports_path: PathBuf,
    /// Serializes read/write cycles.
    lock: Mutex<()>,
}

impl QualityStore {
    /// Opens a [`QualityStore`] under `<project_dir>/.smeltd/`.
    pub fn for_project(project_dir: &Path) -> Self {
        Self {
            rules_path: project_dir.join(".smeltd/quality-rules.json"),
            reports_path: project_dir.join(".smeltd/quality-reports.json"),
            lock: Mutex::new(()),
        }
    }

    /// Lists all reusable quality rules sorted by `id`.
    ///
    /// # Errors
    /// Returns [`QualityError::Io`] if the file cannot be read.
    pub fn list_rules(&self) -> Result<Vec<QualityRule>, QualityError> {
        let _g = self.lock.lock().unwrap_or_else(PoisonError::into_inner);
        let mut items = self.load_json::<Vec<QualityRule>>(&self.rules_path)?;
        items.sort_by(|a, b| a.id.cmp(&b.id));
        Ok(items)
    }

    /// Validates and creates or updates a [`QualityRule`].
    ///
    /// # Errors
    /// Returns [`QualityError::Invalid`] if required fields are missing or invalid.
    pub fn upsert_rule(&self, rule: QualityRule) -> Result<QualityRule, QualityError> {
        validate_rule(&rule)?;
        let _g = self.lock.lock().unwrap_or_else(PoisonError::into_inner);
        let mut items = self.load_json::<Vec<QualityRule>>(&self.rules_path)?;
        if let Some(existing) = items.iter_mut().find(|r| r.id == rule.id) {
            *existing = rule.clone();
        } else {
            items.push(rule.clone());
        }
        self.save_json(&self.rules_path, &items)?;
        Ok(rule)
    }

    /// Deletes a reusable rule by `id`.
    ///
    /// # Errors
    /// Returns [`QualityError::NotFound`] if absent.
    pub fn delete_rule(&self, id: &str) -> Result<(), QualityError> {
        let _g = self.lock.lock().unwrap_or_else(PoisonError::into_inner);
        let mut items = self.load_json::<Vec<QualityRule>>(&self.rules_path)?;
        let Some(pos) = items.iter().position(|r| r.id == id) else {
            return Err(QualityError::NotFound(id.to_string()));
        };
        items.remove(pos);
        self.save_json(&self.rules_path, &items)
    }

    /// Appends a [`QualityReport`] to history (newest first, capped at [`MAX_REPORTS`]).
    ///
    /// # Errors
    /// Returns [`QualityError::Io`] on filesystem failure.
    pub fn record_report(&self, report: &QualityReport) -> Result<(), QualityError> {
        let _g = self.lock.lock().unwrap_or_else(PoisonError::into_inner);
        let mut items = self.load_json::<Vec<QualityReport>>(&self.reports_path)?;
        items.insert(0, report.clone());
        items.truncate(MAX_REPORTS);
        self.save_json(&self.reports_path, &items)
    }

    /// Lists recent [`QualityReport`]s (newest first).
    ///
    /// # Errors
    /// Returns [`QualityError::Io`] on read failure.
    pub fn list_reports(&self) -> Result<Vec<QualityReport>, QualityError> {
        let _g = self.lock.lock().unwrap_or_else(PoisonError::into_inner);
        self.load_json::<Vec<QualityReport>>(&self.reports_path)
    }

    /// Reads a JSON file returning `T::default()` if absent.
    fn load_json<T: serde::de::DeserializeOwned + Default>(
        &self,
        path: &Path,
    ) -> Result<T, QualityError> {
        match std::fs::read(path) {
            Ok(bytes) => serde_json::from_slice(&bytes)
                .map_err(|e| QualityError::Io(format!("parse {}: {e}", path.display()))),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(T::default()),
            Err(e) => Err(QualityError::Io(format!("read {}: {e}", path.display()))),
        }
    }

    /// Atomically writes `val` to `path`.
    fn save_json<T: Serialize>(&self, path: &Path, val: &T) -> Result<(), QualityError> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)
                .map_err(|e| QualityError::Io(format!("create dir: {e}")))?;
        }
        let tmp = path.with_extension("json.tmp");
        let bytes = serde_json::to_vec_pretty(val)
            .map_err(|e| QualityError::Io(format!("serialize json: {e}")))?;
        std::fs::write(&tmp, bytes).map_err(|e| QualityError::Io(format!("write tmp: {e}")))?;
        std::fs::rename(&tmp, path).map_err(|e| QualityError::Io(format!("rename file: {e}")))?;
        Ok(())
    }
}

/// Validates a [`QualityRule`] before saving.
fn validate_rule(rule: &QualityRule) -> Result<(), QualityError> {
    if rule.id.is_empty()
        || rule.id.len() > 64
        || !rule
            .id
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'_')
    {
        return Err(QualityError::Invalid(
            "rule `id` must be 1–64 lowercase alphanumeric, `-`, or `_` characters".to_string(),
        ));
    }
    if rule.name.trim().is_empty() {
        return Err(QualityError::Invalid(
            "rule `name` must not be blank".to_string(),
        ));
    }
    let needs_col = !matches!(
        rule.kind,
        QualityRuleKind::RowCountMin | QualityRuleKind::RowCountMax
    );
    if needs_col && rule.column.as_deref().unwrap_or("").trim().is_empty() {
        return Err(QualityError::Invalid(format!(
            "`column` is required for `{:?}` rule",
            rule.kind
        )));
    }
    if rule.kind == QualityRuleKind::RegexMatch {
        let pat =
            rule.value.as_ref().and_then(Value::as_str).ok_or_else(|| {
                QualityError::Invalid("`regex_match` requires string `value`".into())
            })?;
        Regex::new(pat)
            .map_err(|e| QualityError::Invalid(format!("invalid regex `{pat}`: {e}")))?;
    }
    Ok(())
}

/// Evaluates `rules` against Arrow `batches` and returns one [`RuleResult`] per rule.
pub fn evaluate_rules(rules: &[QualityRule], batches: &[RecordBatch]) -> Vec<RuleResult> {
    let total_rows: u64 = batches.iter().map(|b| b.num_rows() as u64).sum();
    rules
        .iter()
        .map(|rule| evaluate_one(rule, batches, total_rows))
        .collect()
}

/// Evaluates a single [`QualityRule`] over `batches`.
fn evaluate_one(rule: &QualityRule, batches: &[RecordBatch], total_rows: u64) -> RuleResult {
    match rule.kind {
        QualityRuleKind::RowCountMin => {
            let min = rule.value.as_ref().and_then(Value::as_u64).unwrap_or(1);
            let passed = total_rows >= min;
            RuleResult {
                rule_id: rule.id.clone(),
                rule_name: rule.name.clone(),
                kind: rule.kind,
                column: None,
                passed,
                violations: if passed { 0 } else { 1 },
                message: if passed {
                    format!("Row count {total_rows} >= {min}")
                } else {
                    format!("Row count {total_rows} is below minimum {min}")
                },
                sample_failures: Vec::new(),
            }
        }
        QualityRuleKind::RowCountMax => {
            let max = rule.value.as_ref().and_then(Value::as_u64).unwrap_or(0);
            let passed = total_rows <= max;
            RuleResult {
                rule_id: rule.id.clone(),
                rule_name: rule.name.clone(),
                kind: rule.kind,
                column: None,
                passed,
                violations: if passed { 0 } else { 1 },
                message: if passed {
                    format!("Row count {total_rows} <= {max}")
                } else {
                    format!("Row count {total_rows} exceeds maximum {max}")
                },
                sample_failures: Vec::new(),
            }
        }
        _ => evaluate_column_rule(rule, batches),
    }
}

/// Evaluates a column-level [`QualityRule`] over `batches`.
fn evaluate_column_rule(rule: &QualityRule, batches: &[RecordBatch]) -> RuleResult {
    let col_name = rule.column.as_deref().unwrap_or("");
    let col_idx = batches
        .first()
        .and_then(|b| b.schema().index_of(col_name).ok());

    let Some(idx) = col_idx else {
        return RuleResult {
            rule_id: rule.id.clone(),
            rule_name: rule.name.clone(),
            kind: rule.kind,
            column: rule.column.clone(),
            passed: false,
            violations: 1,
            message: format!("Column `{col_name}` not found in dataset"),
            sample_failures: Vec::new(),
        };
    };

    let mut violations: u64 = 0;
    let mut samples: Vec<String> = Vec::new();
    let mut push_sample = |s: String| {
        if samples.len() < MAX_SAMPLE_FAILURES {
            samples.push(s);
        }
    };

    match rule.kind {
        QualityRuleKind::NotNull => {
            for batch in batches {
                violations += batch.column(idx).null_count() as u64;
            }
            if violations > 0 {
                push_sample("null".to_string());
            }
        }
        QualityRuleKind::Unique => {
            let mut seen: HashSet<String> = HashSet::new();
            for batch in batches {
                let arr = batch.column(idx);
                if let Ok(fmt) = ArrayFormatter::try_new(arr.as_ref(), &Default::default()) {
                    for row in 0..arr.len() {
                        if arr.is_null(row) {
                            continue;
                        }
                        let val = fmt.value(row).to_string();
                        if !seen.insert(val.clone()) {
                            violations += 1;
                            push_sample(val);
                        }
                    }
                }
            }
        }
        QualityRuleKind::MinValue => {
            let min_val = rule.value.as_ref().and_then(Value::as_f64).unwrap_or(0.0);
            let mut nums = Vec::new();
            for batch in batches {
                collect_numeric_values(batch.column(idx).as_ref(), &mut nums);
            }
            for v in nums {
                if v < min_val {
                    violations += 1;
                    push_sample(v.to_string());
                }
            }
        }
        QualityRuleKind::MaxValue => {
            let max_val = rule.value.as_ref().and_then(Value::as_f64).unwrap_or(0.0);
            let mut nums = Vec::new();
            for batch in batches {
                collect_numeric_values(batch.column(idx).as_ref(), &mut nums);
            }
            for v in nums {
                if v > max_val {
                    violations += 1;
                    push_sample(v.to_string());
                }
            }
        }
        QualityRuleKind::RegexMatch => {
            let pat = rule.value.as_ref().and_then(Value::as_str).unwrap_or(".*");
            let re = Regex::new(pat).unwrap_or_else(|_| Regex::new(".*").expect("fallback regex"));
            for batch in batches {
                let arr = batch.column(idx);
                if let Ok(fmt) = ArrayFormatter::try_new(arr.as_ref(), &Default::default()) {
                    for row in 0..arr.len() {
                        if arr.is_null(row) {
                            continue;
                        }
                        let val = fmt.value(row).to_string();
                        if !re.is_match(&val) {
                            violations += 1;
                            push_sample(val);
                        }
                    }
                }
            }
        }
        QualityRuleKind::AllowedValues => {
            let allowed: HashSet<String> = rule
                .value
                .as_ref()
                .and_then(Value::as_array)
                .map(|arr| {
                    arr.iter()
                        .map(|v| match v {
                            Value::String(s) => s.clone(),
                            other => other.to_string(),
                        })
                        .collect()
                })
                .unwrap_or_default();
            for batch in batches {
                let arr = batch.column(idx);
                if let Ok(fmt) = ArrayFormatter::try_new(arr.as_ref(), &Default::default()) {
                    for row in 0..arr.len() {
                        if arr.is_null(row) {
                            continue;
                        }
                        let val = fmt.value(row).to_string();
                        if !allowed.contains(&val) {
                            violations += 1;
                            push_sample(val);
                        }
                    }
                }
            }
        }
        QualityRuleKind::RowCountMin | QualityRuleKind::RowCountMax => unreachable!(),
    }

    let passed = violations == 0;
    RuleResult {
        rule_id: rule.id.clone(),
        rule_name: rule.name.clone(),
        kind: rule.kind,
        column: rule.column.clone(),
        passed,
        violations,
        message: if passed {
            format!("Column `{col_name}` passed `{}`", rule.name)
        } else {
            format!("Column `{col_name}` had {violations} violation(s)")
        },
        sample_failures: samples,
    }
}
