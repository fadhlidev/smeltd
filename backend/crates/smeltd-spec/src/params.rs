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
//! A mapping counts as the full form as soon as one of its keys is (or looks
//! like a typo of) `type`, `default`, `required` or `description`. Any other
//! mapping is an object default. Deciding up front, instead of "try full form,
//! fall back to shorthand", means a typo like `type: intt` is reported instead
//! of silently becoming a default value.
//!
//! Checking rules live in [`check_params`], which `Definition::diagnose` calls.

use std::collections::BTreeMap;

use schemars::JsonSchema;
use serde::de::{self, Deserializer};
use serde::{Deserialize, Serialize};
use smeltd_core::{Diagnostic, KeyPath, ValueType};

use crate::vars::is_identifier;
use crate::{shape, suggest};

/// Keys of the full form. Any of them (or a close typo) selects the full form.
const FULL_KEYS: [&str; 4] = ["type", "default", "required", "description"];

/// A declared run parameter, referenced in configs as `${NAME}`.
#[derive(Debug, Clone, PartialEq, Serialize, JsonSchema)]
#[schemars(from = "ParamDecl")]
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

/// Wire shape of a parameter, for the JSON Schema only: the full mapping, or
/// any other value as the default. Deserialising goes through [`from_value`].
#[derive(JsonSchema)]
#[schemars(untagged)]
#[allow(dead_code)] // never constructed: it only describes the schema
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

impl From<ParamFull> for Param {
    /// An omitted type is `string`.
    fn from(f: ParamFull) -> Self {
        Self {
            ty: f.ty.unwrap_or(ValueType::String),
            default: f.default,
            required: f.required,
            description: f.description,
        }
    }
}

impl<'de> Deserialize<'de> for Param {
    /// Same rules as [`from_value`]. Problems become plain serde errors here;
    /// `Definition::from_yaml` calls [`from_value`] directly to keep their paths.
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let v = serde_value::Value::deserialize(d)?;
        from_value(v).map_err(|e| de::Error::custom(e.summary))
    }
}

impl Param {
    /// Turns a value given for parameter `name` into the declared type.
    /// Text (from the command line, an environment file or an environment
    /// variable) is parsed for numbers and booleans; scalars become text for
    /// text-like types; `null` fits every type.
    ///
    /// # Errors
    /// A plain problem, without location, when the value can't be read as the
    /// declared type.
    pub fn accept(
        &self,
        name: &str,
        v: serde_json::Value,
    ) -> Result<serde_json::Value, Diagnostic> {
        coerce(self.ty, v).map_err(|v| {
            Diagnostic::error(format!(
                "Parameter \"{name}\" must be {}, but it is {}.",
                type_wording(self.ty),
                json_wording(&v)
            ))
            .with_detail(format!(
                "param `{name}`: `{v}` is not a valid {}",
                type_name(self.ty)
            ))
        })
    }
}

/// [`Param::accept`] without the wording: the converted value, or the
/// original back when it doesn't fit.
fn coerce(ty: ValueType, v: serde_json::Value) -> Result<serde_json::Value, serde_json::Value> {
    use serde_json::Value as J;
    let text = |s: &str| s.trim().to_owned();
    match (ty, v) {
        (_, J::Null) => Ok(J::Null),
        (ValueType::Json, J::String(s)) => Ok(serde_json::from_str(&s).unwrap_or(J::String(s))),
        (ValueType::Integer, J::String(s)) => text(&s)
            .parse::<i64>()
            .map(J::from)
            .map_err(|_| J::String(s)),
        (ValueType::Number, J::String(s)) => text(&s)
            .parse::<f64>()
            .ok()
            .and_then(serde_json::Number::from_f64)
            .map(J::Number)
            .ok_or(J::String(s)),
        (ValueType::Boolean, J::String(s)) => match text(&s).as_str() {
            "true" => Ok(J::Bool(true)),
            "false" => Ok(J::Bool(false)),
            _ => Err(J::String(s)),
        },
        (
            ValueType::String | ValueType::Date | ValueType::Timestamp | ValueType::Binary,
            v @ (J::Number(_) | J::Bool(_)),
        ) => Ok(J::String(v.to_string())),
        (ty, v) if default_fits(ty, &v) => Ok(v),
        (_, v) => Err(v),
    }
}

/// Reads one parameter declaration. Problem paths are relative to the parameter.
///
/// # Errors
/// The first place where a full-form declaration has the wrong shape.
pub(crate) fn from_value(v: serde_value::Value) -> Result<Param, Diagnostic> {
    if is_full_form(&v) {
        shape::deserialize::<ParamFull>(v).map(Param::from)
    } else {
        Ok(Param {
            ty: ValueType::String,
            default: Some(shape::deserialize(v)?),
            required: false,
            description: None,
        })
    }
}

/// True for a mapping with at least one full-form key, or a close typo of one.
fn is_full_form(v: &serde_value::Value) -> bool {
    let serde_value::Value::Map(map) = v else {
        return false;
    };
    map.keys().any(|k| match k {
        serde_value::Value::String(k) => {
            FULL_KEYS.contains(&k.as_str()) || suggest::did_you_mean(k, FULL_KEYS).is_some()
        }
        _ => false,
    })
}

/// Checks every parameter and returns every problem found.
/// Paths point at `params.NAME` or the offending key below it.
pub(crate) fn check_params(params: &BTreeMap<String, Param>) -> Vec<Diagnostic> {
    let mut out = Vec::new();
    for (name, p) in params {
        let at = KeyPath::root().key("params").key(name);
        if crate::vars::BUILTINS.contains(&name.as_str()) {
            out.push(
                Diagnostic::error(format!(
                    "\"{name}\" is a built-in variable, so it can't be a parameter name. Pick another name."
                ))
                .with_detail(format!("param `{name}`: name is reserved for `${{{name}}}`"))
                .at_path(at.clone()),
            );
        } else if !is_identifier(name) {
            out.push(
                Diagnostic::error(format!(
                    "\"{name}\" can't be used as a parameter name. Use letters, digits and \"_\", and don't start with a digit."
                ))
                .with_detail(format!("param `{name}`: name must match [A-Za-z_][A-Za-z0-9_]*"))
                .at_path(at.clone()),
            );
        }
        match (&p.default, p.required) {
            (Some(_), true) => out.push(
                Diagnostic::error(format!(
                    "Parameter \"{name}\" is required, so it can't also have a default. Remove one of them."
                ))
                .with_detail(format!("param `{name}`: `required` and `default` are both set"))
                .at_path(at.key("required")),
            ),
            (Some(v), false) if !default_fits(p.ty, v) => out.push(
                Diagnostic::error(format!(
                    "The default of \"{name}\" must be {}, but it is {}.",
                    type_wording(p.ty),
                    json_wording(v)
                ))
                .with_detail(format!(
                    "param `{name}`: default `{v}` is not a valid {}",
                    type_name(p.ty)
                ))
                .at_path(at.key("default")),
            ),
            _ => {}
        }
    }
    out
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

/// What a value of `ty` looks like, in plain words.
fn type_wording(ty: ValueType) -> &'static str {
    match ty {
        ValueType::String => "text",
        ValueType::Integer => "a whole number",
        ValueType::Number => "a number",
        ValueType::BigNumber => "a number (or a number written as text)",
        ValueType::Boolean => "true or false",
        ValueType::Date => "a date written as text, like 2026-01-31",
        ValueType::Timestamp => "a timestamp written as text, like 2026-01-31T08:00:00Z",
        ValueType::Binary => "base64 text",
        ValueType::Json => "any value",
    }
}

/// What a JSON value is, in plain words.
fn json_wording(v: &serde_json::Value) -> String {
    use serde_json::Value as J;
    match v {
        J::Null => "empty".to_owned(),
        J::Bool(b) => b.to_string(),
        J::Number(n) => format!("the number {n}"),
        J::String(s) => format!("the text \"{s}\""),
        J::Array(_) => "a list".to_owned(),
        J::Object(_) => "a mapping".to_owned(),
    }
}

/// The type's YAML spelling, for technical details.
fn type_name(ty: ValueType) -> String {
    serde_json::to_value(ty)
        .ok()
        .and_then(|v| v.as_str().map(str::to_owned))
        .unwrap_or_else(|| format!("{ty:?}"))
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::fixtures::yaml;

    /// Parses a `params:` mapping from YAML through the serde impl.
    fn parse(src: &str) -> BTreeMap<String, Param> {
        yaml(src)
    }

    /// Reads one declaration the way `from_yaml` does and returns its problem.
    fn decl_err(src: &str) -> Diagnostic {
        let v: serde_value::Value = yaml(src);
        from_value(v).expect_err("should fail")
    }

    /// Summaries of every problem in `src`.
    fn errs(src: &str) -> Vec<String> {
        check_params(&parse(src))
            .into_iter()
            .map(|d| d.summary)
            .collect()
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
        let p = &parse("CONN: { host: db, port: 5432, user: x, name: y }")["CONN"];
        assert_eq!(
            p.default,
            Some(json!({ "host": "db", "port": 5432, "user": "x", "name": "y" }))
        );
    }

    /// Typos inside the full form are reported, never turned into a default.
    #[test]
    fn full_form_typos_are_errors() {
        let d = decl_err("{ type: intt }");
        assert_eq!(
            d.summary,
            "\"intt\" is not a valid value for \"type\". Did you mean \"integer\"?"
        );
        assert_eq!(
            d.location.path.map(|p| p.to_string()).as_deref(),
            Some("type")
        );
        assert_eq!(
            decl_err("{ typ: integer }").summary,
            "Unknown key \"typ\". Did you mean \"type\"?"
        );
        assert_eq!(
            decl_err("{ type: integer, desc: x }").summary,
            "Unknown key \"desc\". Did you mean \"description\"?"
        );
        let opts = crate::load::yaml_options();
        assert!(
            serde_saphyr::from_str_with_options::<BTreeMap<String, Param>>(
                "N: { type: intt }",
                opts
            )
            .is_err()
        );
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
        assert!(check_params(&parse(src)).is_empty());
    }

    /// A default with the wrong shape names the param, the expected and actual value.
    #[test]
    fn rejects_mismatched_defaults() {
        let ds = check_params(&parse("N: { type: integer, default: 1.5 }"));
        assert_eq!(
            ds[0].summary,
            "The default of \"N\" must be a whole number, but it is the number 1.5."
        );
        assert_eq!(
            ds[0].detail.as_deref(),
            Some("param `N`: default `1.5` is not a valid integer")
        );
        assert_eq!(
            ds[0]
                .location
                .path
                .as_ref()
                .map(ToString::to_string)
                .as_deref(),
            Some("params.N.default")
        );
        assert_eq!(
            errs("B: { type: boolean, default: 'yes' }"),
            ["The default of \"B\" must be true or false, but it is the text \"yes\"."]
        );
        assert!(errs("D: { type: date, default: 3 }")[0].contains("a date"));
        assert!(errs("F: { type: number, default: '1' }")[0].contains("a number"));
        assert!(errs("S: { type: string, default: [1] }")[0].ends_with("but it is a list."));
        assert!(errs("K: { type: big_number, default: true }")[0].ends_with("but it is true."));
        assert!(errs("O: { type: binary, default: {} }")[0].contains("base64 text"));
        assert!(errs("P: { type: timestamp, default: 1 }")[0].contains("timestamp"));
    }

    /// Required + default is contradictory.
    #[test]
    fn rejects_required_with_default() {
        assert!(errs("A: { required: true, default: x }")[0].contains("can't also have a default"));
    }

    /// Names must be usable inside `${...}`; every bad name is reported.
    #[test]
    fn rejects_bad_names() {
        for name in ["1A", "A-B", "A B", "é", "\"\""] {
            let es = errs(&format!("{name}: x"));
            assert!(
                es[0].contains("can't be used as a parameter name"),
                "{name}"
            );
        }
        assert_eq!(errs("1A: x\n2B: y").len(), 2);
    }

    /// Built-in names like `today` are reserved.
    #[test]
    fn rejects_builtin_names() {
        assert_eq!(
            errs("today: x"),
            [
                "\"today\" is a built-in variable, so it can't be a parameter name. Pick another name."
            ]
        );
    }

    /// Given values are read as the declared type.
    #[test]
    fn accepts_values_as_their_type() {
        let p = |ty: &str| {
            parse(&format!("A: {{ type: {ty} }}"))
                .remove("A")
                .expect("A")
        };
        let ok = |ty: &str, v: serde_json::Value| p(ty).accept("A", v).expect("fits");
        assert_eq!(ok("integer", json!(" 7 ")), json!(7));
        assert_eq!(ok("integer", json!(7)), json!(7));
        assert_eq!(ok("number", json!("1.5")), json!(1.5));
        assert_eq!(ok("boolean", json!("true")), json!(true));
        assert_eq!(ok("boolean", json!("false")), json!(false));
        assert_eq!(ok("string", json!(5)), json!("5"));
        assert_eq!(ok("date", json!(true)), json!("true"));
        assert_eq!(ok("json", json!("[1]")), json!([1]));
        assert_eq!(ok("json", json!("plain")), json!("plain"));
        assert_eq!(ok("big_number", json!("1.25")), json!("1.25"));
        assert_eq!(ok("integer", json!(null)), json!(null));
        let bad = |ty: &str, v| p(ty).accept("A", v).expect_err("bad").summary;
        assert_eq!(
            bad("integer", json!("x")),
            "Parameter \"A\" must be a whole number, but it is the text \"x\"."
        );
        assert!(bad("number", json!("nan?")).contains("a number"));
        assert!(bad("boolean", json!("yes")).contains("true or false"));
        assert!(bad("string", json!([1])).contains("a list"));
        assert!(bad("integer", json!(1.5)).contains("the number 1.5"));
    }

    /// An empty map is fine.
    #[test]
    fn empty_params_pass() {
        assert!(check_params(&BTreeMap::new()).is_empty());
    }

    /// Wording helpers cover every type and value kind.
    #[test]
    fn wording_helpers() {
        assert_eq!(type_name(ValueType::BigNumber), "big_number");
        assert_eq!(type_wording(ValueType::Json), "any value");
        assert_eq!(type_wording(ValueType::String), "text");
        assert_eq!(json_wording(&json!(null)), "empty");
        assert_eq!(json_wording(&json!({})), "a mapping");
        assert!(!is_full_form(&serde_value::Value::U8(1)));
        let numeric_key = serde_value::Value::Map(
            [(serde_value::Value::U8(1), serde_value::Value::U8(1))].into(),
        );
        assert!(!is_full_form(&numeric_key));
    }
}
