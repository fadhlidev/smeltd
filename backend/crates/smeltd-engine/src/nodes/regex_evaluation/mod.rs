//! `regex_evaluation`: tests a text field against a regular expression,
//! appending a boolean match flag and optional typed capture group columns.
//!
//! ```yaml
//! - id: parse_code
//!   type: regex_evaluation
//!   field: raw_code
//!   pattern: "^(?P<prefix>[A-Z]+)-(\\d+)$"
//!   result_field: is_valid        # default "match"
//!   captures:
//!     - { name: prefix, group: prefix }
//!     - { name: number, group: 2, type: integer }
//! ```
//!
//! By default (`full_match: true`), the entire field value must match `pattern`.
//! Set `full_match: false` to search for a match anywhere inside the value.
//! Null values yield `false` for `result_field` and `null` for all captures.
//! If a captured string fails type conversion, the record is routed to the
//! error link (`bad_value`) or fails the node when no error link is attached.

mod exec;
#[cfg(test)]
mod tests;

use std::collections::HashSet;

use arrow_schema::DataType;
use regex::{Regex, RegexBuilder};
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath, ValueType};

use crate::pipeline::Node;
use crate::registry::{Category, NodeSpec};
use crate::types::{Converter, Format};
use exec::Evaluator;

/// Node type marker.
pub struct RegexEvaluation;

/// Capture group selector: either a 1-based index or a named capture group.
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(untagged)]
pub enum CaptureGroup {
    /// 1-based capture group index (0 is the entire match).
    Index(usize),
    /// Named capture group (`(?P<name>...)` or `(?<name>...)`).
    Name(String),
}

/// One capture group extracted into a new column.
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct CaptureField {
    /// Output field name.
    pub name: String,
    /// Capture group index (1-based) or name. Defaults to `1 + position`.
    #[serde(default)]
    pub group: Option<CaptureGroup>,
    /// Output logical type (default `string`).
    #[serde(rename = "type", default = "default_string")]
    pub value_type: ValueType,
    /// Scale for `big_number` fields.
    #[serde(default)]
    pub scale: Option<i8>,
    /// Optional format mask for parsing dates or numbers.
    #[serde(default)]
    pub format: Format,
}

/// Config of [`RegexEvaluation`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct RegexEvaluationConfig {
    /// Incoming text field to evaluate.
    #[schemars(extend("x-smeltd-widget" = "field"))]
    pub field: String,
    /// Regular expression pattern.
    pub pattern: String,
    /// Output boolean field holding whether the value matched (default `"match"`).
    #[serde(default = "default_result")]
    pub result_field: String,
    /// Require the entire value to match `pattern` (default `true`).
    #[serde(default = "yes")]
    pub full_match: bool,
    /// Case-insensitive matching (`(?i)`).
    #[serde(default)]
    pub case_insensitive: bool,
    /// Multi-line anchors (`^`/`$` match line boundaries).
    #[serde(default)]
    pub multiline: bool,
    /// Allow `.` to match newline characters (`(?s)`).
    #[serde(default)]
    pub dot_matches_new_line: bool,
    /// Enable Unicode character classes (default `true`).
    #[serde(default = "yes")]
    pub unicode: bool,
    /// Optional capture groups extracted into additional output columns.
    #[serde(default)]
    pub captures: Vec<CaptureField>,
}

/// Default `result_field`.
fn default_result() -> String {
    "match".to_owned()
}

/// Default `type` for capture fields.
fn default_string() -> ValueType {
    ValueType::String
}

/// Default `true`.
fn yes() -> bool {
    true
}

impl NodeSpec for RegexEvaluation {
    const TYPE: &'static str = "regex_evaluation";
    const CATEGORY: Category = Category::Scripting;
    const ICON: &'static str = "regex";
    type Config = RegexEvaluationConfig;
    const DESCRIPTION: &'static str = "Evaluates a regular expression against a text field and optionally extracts capture groups.";
    const EXAMPLE: &'static str = r#"- id: parse_code
  type: regex_evaluation
  field: raw_code
  pattern: "(?P<prefix>[A-Z]+)-(\\d+)"
  result_field: is_valid
  captures:
    - { name: prefix, group: prefix }
    - { name: number, group: 2, type: integer }
"#;

    /// Compiles the regex and validates capture group references and converters.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        Ok(Box::new(Evaluator::new(check(config)?)))
    }
}

/// Validated configuration passed to [`Evaluator`].
pub(super) struct Checked {
    /// Incoming text field name.
    pub field: String,
    /// Compiled regular expression.
    pub regex: Regex,
    /// Output boolean field name.
    pub result_field: String,
    /// Validated capture extractors.
    pub captures: Vec<CheckedCapture>,
}

/// Validated capture group extraction spec.
pub(super) struct CheckedCapture {
    /// Output column name.
    pub name: String,
    /// Resolved group index in [`Regex::captures`].
    pub group_index: usize,
    /// Target logical type.
    pub value_type: ValueType,
    /// Optional scale for `big_number`.
    pub scale: Option<i8>,
    /// Optional format mask for diagnostic messages.
    pub mask: Option<String>,
    /// Converter from `Utf8` to the target Arrow type (`None` for plain strings).
    pub converter: Option<Converter>,
}

/// Checks and compiles `config`.
///
/// # Errors
/// Blank field/result names, invalid regex syntax, out-of-range or unknown
/// capture groups, duplicate output names, or invalid format masks.
fn check(config: RegexEvaluationConfig) -> Result<Checked, Diagnostic> {
    if config.field.trim().is_empty() {
        return Err(Diagnostic::error("\"field\" needs a field name.")
            .at_path(KeyPath::root().key("field")));
    }
    if config.result_field.trim().is_empty() {
        return Err(Diagnostic::error("\"result_field\" can't be empty.")
            .at_path(KeyPath::root().key("result_field")));
    }
    let effective = if config.full_match {
        format!(r"\A(?:{})\z", config.pattern)
    } else {
        config.pattern.clone()
    };
    let regex = RegexBuilder::new(&effective)
        .case_insensitive(config.case_insensitive)
        .multi_line(config.multiline)
        .dot_matches_new_line(config.dot_matches_new_line)
        .unicode(config.unicode)
        .build()
        .map_err(|e| {
            Diagnostic::error("Invalid regular expression in \"pattern\".")
                .with_detail(e.to_string())
                .at_path(KeyPath::root().key("pattern"))
        })?;

    let num_groups = regex.captures_len();
    let mut seen = HashSet::with_capacity(config.captures.len() + 1);
    seen.insert(config.result_field.clone());

    let mut captures = Vec::with_capacity(config.captures.len());
    for (i, cap) in config.captures.into_iter().enumerate() {
        let at = KeyPath::root().key("captures").index(i);
        if cap.name.trim().is_empty() {
            return Err(
                Diagnostic::error("Capture \"name\" can't be empty.").at_path(at.key("name"))
            );
        }
        if !seen.insert(cap.name.clone()) {
            return Err(Diagnostic::error(format!(
                "Output field \"{}\" is listed twice.",
                cap.name
            ))
            .at_path(at.key("name")));
        }
        let group_index = match cap.group {
            None => {
                let idx = i + 1;
                if idx >= num_groups {
                    return Err(Diagnostic::error(format!(
                        "Capture group {idx} does not exist in \"pattern\" (only {} group(s)).",
                        num_groups.saturating_sub(1)
                    ))
                    .at_path(at.clone().key("group")));
                }
                idx
            }
            Some(CaptureGroup::Index(idx)) => {
                if idx >= num_groups {
                    return Err(Diagnostic::error(format!(
                        "Capture group {idx} does not exist in \"pattern\" (only {} group(s)).",
                        num_groups.saturating_sub(1)
                    ))
                    .at_path(at.clone().key("group")));
                }
                idx
            }
            Some(CaptureGroup::Name(ref gname)) => regex
                .capture_names()
                .enumerate()
                .find_map(|(idx, n)| (n == Some(gname.as_str())).then_some(idx))
                .ok_or_else(|| {
                    Diagnostic::error(format!(
                        "Named capture group \"{gname}\" was not found in \"pattern\"."
                    ))
                    .at_path(at.clone().key("group"))
                })?,
        };
        if cap.scale.is_some() && cap.value_type != ValueType::BigNumber {
            return Err(Diagnostic::error(
                "\"scale\" only applies when \"type\" is \"big_number\".",
            )
            .at_path(at.key("scale")));
        }
        let converter = if cap.value_type == ValueType::String && cap.format == Format::default() {
            None
        } else {
            Some(
                Converter::new(&DataType::Utf8, cap.value_type, cap.scale, &cap.format)
                    .map_err(|d| d.at_path(at.key("format")))?,
            )
        };
        captures.push(CheckedCapture {
            name: cap.name,
            group_index,
            value_type: cap.value_type,
            scale: cap.scale,
            mask: cap.format.mask,
            converter,
        });
    }

    Ok(Checked {
        field: config.field,
        regex,
        result_field: config.result_field,
        captures,
    })
}
