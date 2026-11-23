//! Record conditions: a small tree of comparisons (`all`, `any`, `not`, and
//! leaves like `{ field: age, op: ge, value: 18 }`) evaluated a whole batch at
//! a time with Arrow compute kernels.
//!
//! Three stages, so each piece of work happens once:
//! 1. [`Condition`] is the YAML shape. [`Condition::compile`] checks it and
//!    compiles regexes, while the file is being validated.
//! 2. [`Rule::bind`] resolves field names to columns and turns values into
//!    typed scalars, once per input schema.
//! 3. [`Matcher::mask`] evaluates a bound rule per batch. No per-record work
//!    besides the kernels themselves.
//!
//! A comparison with an empty (null) value is never true, also under `not`
//! (`not` of unknown stays unknown). Use `is_null` to pick empty values.

mod bind;
mod rule;

#[cfg(test)]
mod tests;

use schemars::JsonSchema;
use serde::Deserialize;

use crate::types::Format;

pub use bind::Matcher;
pub use rule::Rule;

/// One condition as written in YAML. Exactly one of `all`, `any`, `not` or
/// `field` is set; [`Condition::compile`] enforces this with a precise message.
#[derive(Debug, Clone, Default, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Condition {
    /// True when every listed condition is true.
    #[serde(default)]
    pub all: Option<Vec<Condition>>,
    /// True when at least one listed condition is true.
    #[serde(default)]
    pub any: Option<Vec<Condition>>,
    /// True when the inner condition is false.
    #[serde(default)]
    pub not: Option<Box<Condition>>,
    /// Field the comparison reads.
    #[serde(default)]
    #[schemars(extend("x-smeltd-widget" = "field"))]
    pub field: Option<String>,
    /// How the field is compared.
    #[serde(default)]
    pub op: Option<Op>,
    /// Value to compare with: one value, or a list for `in`. Read as the
    /// field's type (`"2024-01-31"` for a date field).
    #[serde(default)]
    pub value: Option<serde_json::Value>,
    /// Other field to compare with, instead of `value`.
    #[serde(default)]
    #[schemars(extend("x-smeltd-widget" = "field"))]
    pub other: Option<String>,
    /// How a text `value` is read, e.g. `mask: "%d/%m/%Y"` for dates.
    #[serde(default)]
    pub format: Format,
}

/// Comparison of a leaf condition.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum Op {
    /// Equal.
    Eq,
    /// Not equal.
    Ne,
    /// Less than.
    Lt,
    /// Less than or equal.
    Le,
    /// Greater than.
    Gt,
    /// Greater than or equal.
    Ge,
    /// Equal to one of the listed values.
    In,
    /// The field is empty.
    IsNull,
    /// The field is not empty.
    IsNotNull,
    /// Text contains the value.
    Contains,
    /// Text starts with the value.
    StartsWith,
    /// Text ends with the value.
    EndsWith,
    /// Text matches the regular expression in `value` (anywhere, unless
    /// anchored with `^`/`$`).
    Matches,
}

impl Op {
    /// Name as written in YAML, for messages.
    pub fn name(self) -> &'static str {
        match self {
            Self::Eq => "eq",
            Self::Ne => "ne",
            Self::Lt => "lt",
            Self::Le => "le",
            Self::Gt => "gt",
            Self::Ge => "ge",
            Self::In => "in",
            Self::IsNull => "is_null",
            Self::IsNotNull => "is_not_null",
            Self::Contains => "contains",
            Self::StartsWith => "starts_with",
            Self::EndsWith => "ends_with",
            Self::Matches => "matches",
        }
    }
}
