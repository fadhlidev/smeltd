//! `data_validator`: validates every incoming record against a list of field
//! rules, passing valid records downstream and routing failures to the error link.
//!
//! ```yaml
//! - id: check_orders
//!   type: data_validator
//!   report_all_errors: false
//!   rules:
//!     - name: id_present
//!       field: id
//!       null_allowed: false
//!       min_value: 1
//!     - name: email_format
//!       field: email
//!       regex_expected: "^[^@]+@[^@]+\\.[^@]+$"
//! ```

mod exec;
#[cfg(test)]
mod tests;

use regex::Regex;
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use crate::pipeline::Node;
use crate::registry::{Category, NodeSpec};
use exec::Validator;

/// Node type marker.
pub struct DataValidator;

/// One field validation rule.
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ValidationRule {
    /// Optional human-readable rule name (used in error code if `error_code` is omitted).
    #[serde(default)]
    pub name: Option<String>,
    /// Incoming field to validate.
    #[schemars(extend("x-smeltd-widget" = "field"))]
    pub field: String,
    /// Custom error code emitted on rejection (defaults to `name` or `"validation_failed"`).
    #[serde(default)]
    pub error_code: Option<String>,
    /// Custom error description emitted on rejection.
    #[serde(default)]
    pub error_description: Option<String>,
    /// Whether `null` values are allowed (default `true`).
    #[serde(default = "yes")]
    pub null_allowed: bool,
    /// When `true`, only `null` values are allowed (default `false`).
    #[serde(default)]
    pub only_null_allowed: bool,
    /// When `true`, string values must contain only ASCII digits (default `false`).
    #[serde(default)]
    pub only_numeric_allowed: bool,
    /// Minimum character length for text representation.
    #[serde(default)]
    pub min_length: Option<usize>,
    /// Maximum character length for text representation.
    #[serde(default)]
    pub max_length: Option<usize>,
    /// Minimum numeric value (inclusive).
    #[serde(default)]
    pub min_value: Option<f64>,
    /// Maximum numeric value (inclusive).
    #[serde(default)]
    pub max_value: Option<f64>,
    /// Required prefix on text values.
    #[serde(default)]
    pub start_string: Option<String>,
    /// Required suffix on text values.
    #[serde(default)]
    pub end_string: Option<String>,
    /// Forbidden prefix on text values.
    #[serde(default)]
    pub start_string_not_allowed: Option<String>,
    /// Forbidden suffix on text values.
    #[serde(default)]
    pub end_string_not_allowed: Option<String>,
    /// Regular expression that the value must match.
    #[serde(default)]
    pub regex_expected: Option<String>,
    /// Regular expression that the value must NOT match.
    #[serde(default)]
    pub regex_not_allowed: Option<String>,
    /// Whitelist of allowed values (compared as text).
    #[serde(default)]
    pub allowed_values: Option<Vec<String>>,
}

/// Default `true`.
fn yes() -> bool {
    true
}

/// Config of [`DataValidator`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct DataValidatorConfig {
    /// When `true`, evaluates every rule on a record and combines all failing
    /// messages; when `false` (default), stops at the first failing rule.
    #[serde(default)]
    pub report_all_errors: bool,
    /// Validation rules evaluated against each record.
    pub rules: Vec<ValidationRule>,
}

impl NodeSpec for DataValidator {
    const TYPE: &'static str = "data_validator";
    const CATEGORY: Category = Category::Utility;
    const ICON: &'static str = "shield-check";
    type Config = DataValidatorConfig;
    const DESCRIPTION: &'static str =
        "Validates incoming records against field rules and routes failures to the error link.";
    const EXAMPLE: &'static str = r#"- id: check_orders
  type: data_validator
  rules:
    - name: id_present
      field: id
      null_allowed: false
      min_value: 1
    - name: status_allowed
      field: status
      allowed_values: ["new", "paid", "shipped"]
"#;

    /// Validates rule definitions and compiles regex patterns once.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        Ok(Box::new(Validator::new(check(config)?)))
    }
}

/// Validated configuration passed to [`Validator`].
pub(super) struct Checked {
    /// Report every failing rule per record instead of stopping at the first.
    pub report_all_errors: bool,
    /// Compiled rules.
    pub rules: Vec<CheckedRule>,
}

/// One validated and compiled rule.
pub(super) struct CheckedRule {
    /// Target field name.
    pub field: String,
    /// Rejection code.
    pub code: String,
    /// Optional custom description.
    pub description: Option<String>,
    /// Allow null values.
    pub null_allowed: bool,
    /// Allow only null values.
    pub only_null_allowed: bool,
    /// Require all ASCII digits.
    pub only_numeric_allowed: bool,
    /// Minimum char length.
    pub min_length: Option<usize>,
    /// Maximum char length.
    pub max_length: Option<usize>,
    /// Minimum numeric value.
    pub min_value: Option<f64>,
    /// Maximum numeric value.
    pub max_value: Option<f64>,
    /// Required prefix.
    pub start_string: Option<String>,
    /// Required suffix.
    pub end_string: Option<String>,
    /// Forbidden prefix.
    pub start_string_not_allowed: Option<String>,
    /// Forbidden suffix.
    pub end_string_not_allowed: Option<String>,
    /// Compiled required regex.
    pub regex_expected: Option<Regex>,
    /// Compiled forbidden regex.
    pub regex_not_allowed: Option<Regex>,
    /// Optional allowed value list.
    pub allowed_values: Option<Vec<String>>,
}

/// Checks `config` and compiles all regex patterns.
///
/// # Errors
/// Empty `rules`, blank `field`, invalid min/max bounds, or invalid regex.
fn check(config: DataValidatorConfig) -> Result<Checked, Diagnostic> {
    if config.rules.is_empty() {
        return Err(
            Diagnostic::error("\"rules\" needs at least one validation rule.")
                .at_path(KeyPath::root().key("rules")),
        );
    }
    let mut rules = Vec::with_capacity(config.rules.len());
    for (i, r) in config.rules.into_iter().enumerate() {
        let at = KeyPath::root().key("rules").index(i);
        if r.field.trim().is_empty() {
            return Err(
                Diagnostic::error("Rule \"field\" can't be empty.").at_path(at.key("field"))
            );
        }
        if !r.null_allowed && r.only_null_allowed {
            return Err(Diagnostic::error(
                "A rule can't set both \"null_allowed: false\" and \"only_null_allowed: true\".",
            )
            .at_path(at.key("only_null_allowed")));
        }
        if let (Some(min_l), Some(max_l)) = (r.min_length, r.max_length)
            && min_l > max_l
        {
            return Err(
                Diagnostic::error("\"min_length\" can't exceed \"max_length\".")
                    .at_path(at.key("min_length")),
            );
        }
        if let (Some(min_v), Some(max_v)) = (r.min_value, r.max_value)
            && min_v > max_v
        {
            return Err(
                Diagnostic::error("\"min_value\" can't exceed \"max_value\".")
                    .at_path(at.key("min_value")),
            );
        }
        let regex_expected = r
            .regex_expected
            .map(|p| {
                Regex::new(&p).map_err(|e| {
                    Diagnostic::error("Invalid \"regex_expected\" pattern.")
                        .with_detail(e.to_string())
                        .at_path(at.clone().key("regex_expected"))
                })
            })
            .transpose()?;
        let regex_not_allowed = r
            .regex_not_allowed
            .map(|p| {
                Regex::new(&p).map_err(|e| {
                    Diagnostic::error("Invalid \"regex_not_allowed\" pattern.")
                        .with_detail(e.to_string())
                        .at_path(at.clone().key("regex_not_allowed"))
                })
            })
            .transpose()?;
        let code = r
            .error_code
            .filter(|s| !s.trim().is_empty())
            .or_else(|| r.name.filter(|s| !s.trim().is_empty()))
            .unwrap_or_else(|| "validation_failed".to_owned());

        rules.push(CheckedRule {
            field: r.field,
            code,
            description: r.error_description,
            null_allowed: r.null_allowed,
            only_null_allowed: r.only_null_allowed,
            only_numeric_allowed: r.only_numeric_allowed,
            min_length: r.min_length,
            max_length: r.max_length,
            min_value: r.min_value,
            max_value: r.max_value,
            start_string: r.start_string,
            end_string: r.end_string,
            start_string_not_allowed: r.start_string_not_allowed,
            end_string_not_allowed: r.end_string_not_allowed,
            regex_expected,
            regex_not_allowed,
            allowed_values: r.allowed_values,
        });
    }
    Ok(Checked {
        report_all_errors: config.report_all_errors,
        rules,
    })
}
