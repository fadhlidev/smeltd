//! Run parameters declared by a pipeline or workflow.
//!
//! A parameter is written either in full form or as a bare default value:
//!
//! ```yaml
//! params:
//!   GREETING: hello            # shorthand: string, optional, default "hello"
//!   RUN_DATE:                  # full form
//!     type: date
//!     required: true
//!     description: Business date to load
//! ```
//!
//! Both forms deserialise into [`Param`]. Checking rules lives in
//! [`check_params`], which `Definition::validate` calls.

use std::collections::BTreeMap;

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use smeltd_core::{Error, Result, ValueType};

/// A declared run parameter, referenced in configs as `${NAME}`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(from = "ParamDecl")]
pub struct Param {
    /// Logical type the value must have. Defaults to [`ValueType::String`].
    #[serde(rename = "type")]
    pub ty: ValueType,
    /// Value used when the run doesn't supply one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default: Option<serde_json::Value>,
    /// If true, every run must supply a value. Mutually exclusive with `default`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub required: bool,
    /// One-line hint shown next to the input in Studio's run dialog.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
}

/// Wire shape of a parameter: the full mapping, or any other value as the default.
///
/// `Full` comes first and denies unknown keys, so an object default like
/// `{ host: x }` falls through to `Short` instead of being misread.
#[derive(Deserialize, JsonSchema)]
#[serde(untagged)]
enum ParamDecl {
    /// `{ type, default, required, description }`, every key optional.
    Full(ParamFull),
    /// Bare value. It becomes an optional string parameter with that default.
    Short(serde_json::Value),
}

/// Full-form keys. Kept separate from [`Param`] so the type default lives in one place.
#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct ParamFull {
    /// See [`Param::ty`].
    #[serde(rename = "type", default)]
    ty: Option<ValueType>,
    /// See [`Param::default`].
    #[serde(default)]
    default: Option<serde_json::Value>,
    /// See [`Param::required`].
    #[serde(default)]
    required: bool,
    /// See [`Param::description`].
    #[serde(default)]
    description: Option<String>,
}

impl From<ParamDecl> for Param {
    /// Normalises both wire forms. An omitted type is `string`.
    fn from(decl: ParamDecl) -> Self {
        match decl {
            ParamDecl::Full(f) => Self {
                ty: f.ty.unwrap_or(ValueType::String),
                default: f.default,
                required: f.required,
                description: f.description,
            },
            ParamDecl::Short(v) => Self {
                ty: ValueType::String,
                default: Some(v),
                required: false,
                description: None,
            },
        }
    }
}

/// Checks every parameter and fails on the first problem.
///
/// # Errors
/// [`Error::InvalidDefinition`] if a name isn't a valid `${NAME}` identifier, a
/// parameter is both required and defaulted, or a default has the wrong JSON shape
/// for its type.
pub(crate) fn check_params(params: &BTreeMap<String, Param>) -> Result<()> {
    for (name, p) in params {
        if !is_identifier(name) {
            return Err(invalid(format!(
                "param `{name}`: name must match [A-Za-z_][A-Za-z0-9_]*"
            )));
        }
        match (&p.default, p.required) {
            (Some(_), true) => {
                return Err(invalid(format!(
                    "param `{name}`: `required` and `default` can't both be set"
                )));
            }
            (Some(v), false) if !default_fits(p.ty, v) => {
                return Err(invalid(format!(
                    "param `{name}`: default `{v}` is not a valid {}",
                    type_name(p.ty)
                )));
            }
            _ => {}
        }
    }
    Ok(())
}

/// True for names usable in `${NAME}`: an ASCII letter or `_`, then letters, digits or `_`.
fn is_identifier(name: &str) -> bool {
    let mut chars = name.chars();
    chars
        .next()
        .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

/// Shape check of a default against its declared type.
///
/// Only the JSON shape is checked here. Parsing date/timestamp/decimal text is the
/// engine's job (format masks arrive with the full type system).
fn default_fits(ty: ValueType, v: &serde_json::Value) -> bool {
    use serde_json::Value as J;
    match (ty, v) {
        (_, J::Null) | (ValueType::Json, _) => true,
        (ValueType::Integer, J::Number(n)) => n.is_i64(),
        (ValueType::Number, J::Number(_)) => true,
        (ValueType::BigNumber, J::Number(_) | J::String(_)) => true,
        (ValueType::Boolean, J::Bool(_)) => true,
        (
            ValueType::String | ValueType::Date | ValueType::Timestamp | ValueType::Binary,
            J::String(_),
        ) => true,
        _ => false,
    }
}

/// The type's YAML spelling, for error messages.
fn type_name(ty: ValueType) -> String {
    serde_json::to_value(ty)
        .ok()
        .and_then(|v| v.as_str().map(str::to_owned))
        .unwrap_or_else(|| format!("{ty:?}"))
}

/// Shorthand for an [`Error::InvalidDefinition`].
fn invalid(msg: String) -> Error {
    Error::InvalidDefinition(msg)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    /// Parses a `params:` mapping from YAML.
    fn parse(src: &str) -> BTreeMap<String, Param> {
        serde_norway::from_str(src).expect("params parse")
    }

    /// Returns the `InvalidDefinition` message for `src`, or panics.
    fn err(src: &str) -> String {
        match check_params(&parse(src)) {
            Err(Error::InvalidDefinition(m)) => m,
            other => panic!("expected InvalidDefinition, got {other:?}"),
        }
    }

    /// A bare value becomes an optional string param with that default.
    #[test]
    fn shorthand_is_a_string_default() {
        let p = &parse("A: hello")["A"];
        assert_eq!(p.ty, ValueType::String);
        assert_eq!(p.default, Some(json!("hello")));
        assert!(!p.required && p.description.is_none());
    }

    /// Full form reads every key, and an omitted type means string.
    #[test]
    fn full_form_reads_all_keys() {
        let ps =
            parse("D: { type: date, required: true, description: Load date }\nN: { default: x }");
        assert_eq!(ps["D"].ty, ValueType::Date);
        assert!(ps["D"].required && ps["D"].default.is_none());
        assert_eq!(ps["D"].description.as_deref(), Some("Load date"));
        assert_eq!(ps["N"].ty, ValueType::String);
    }

    /// A mapping with non-param keys is a JSON default, not a typo'd full form.
    #[test]
    fn object_default_falls_back_to_shorthand() {
        let p = &parse("CONN: { host: db, port: 5432 }")["CONN"];
        assert_eq!(p.default, Some(json!({ "host": "db", "port": 5432 })));
    }

    /// Serialising skips empty optional keys, so files round-trip cleanly.
    #[test]
    fn serialises_compactly() {
        let ps = parse("A: hello\nB: { type: integer, required: true }");
        assert_eq!(
            serde_json::to_value(&ps).expect("serialise"),
            json!({
                "A": { "type": "string", "default": "hello" },
                "B": { "type": "integer", "required": true }
            })
        );
    }

    /// Valid declarations of every type pass.
    #[test]
    fn accepts_matching_defaults() {
        let src = "S: x\nI: { type: integer, default: -3 }\nF: { type: number, default: 1.5 }
B: { type: boolean, default: true }\nBN1: { type: big_number, default: '12.30' }
BN2: { type: big_number, default: 7 }\nD: { type: date, default: '2026-01-01' }
T: { type: timestamp, default: '2026-01-01T00:00:00Z' }\nJ: { type: json, default: [1] }
BIN: { type: binary, default: aGk= }\nNUL: { type: integer, default: null }
R: { type: integer, required: true }\n_x1: y";
        check_params(&parse(src)).expect("valid");
    }

    /// A default with the wrong shape names the param and the expected type.
    #[test]
    fn rejects_mismatched_defaults() {
        assert_eq!(
            err("N: { type: integer, default: 1.5 }"),
            "param `N`: default `1.5` is not a valid integer"
        );
        assert!(err("B: { type: boolean, default: 'yes' }").contains("boolean"));
        assert!(err("D: { type: date, default: 3 }").contains("date"));
        assert!(err("F: { type: number, default: '1' }").contains("number"));
        assert!(err("S: { type: string, default: 1 }").contains("string"));
        assert!(err("K: { type: big_number, default: true }").contains("big_number"));
    }

    /// Required + default is contradictory.
    #[test]
    fn rejects_required_with_default() {
        assert!(err("A: { required: true, default: x }").contains("can't both be set"));
    }

    /// Names must be usable inside `${...}`.
    #[test]
    fn rejects_bad_names() {
        for name in ["1A", "A-B", "A B", "é", "\"\""] {
            assert!(
                err(&format!("{name}: x")).contains("name must match"),
                "{name}"
            );
        }
    }

    /// An empty map is fine.
    #[test]
    fn empty_params_pass() {
        check_params(&BTreeMap::new()).expect("empty");
    }

    /// The error-message helper uses the YAML spelling of each type.
    #[test]
    fn type_names_are_snake_case() {
        assert_eq!(type_name(ValueType::BigNumber), "big_number");
        assert_eq!(type_name(ValueType::Json), "json");
    }
}
