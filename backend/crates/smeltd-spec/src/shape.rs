//! Turns serde "wrong shape" errors into plain-language [`Diagnostic`]s.
//!
//! Documents are deserialised from a `serde_value::Value` through
//! `serde_path_to_error`, so every failure arrives as a structured
//! [`DeserializerError`] plus the key path where it happened. This module only
//! words that for humans; the raw message is kept as the technical detail.

use serde::de::DeserializeOwned;
use serde_value::{DeserializerError, Unexpected, Value, ValueDeserializer};
use smeltd_core::{Diagnostic, KeyPath, PathSegment};

use crate::suggest;

/// Deserialises `value` as `T`, describing the first mismatch as a [`Diagnostic`]
/// whose path is relative to `value`.
///
/// # Errors
/// The first place where `value` doesn't fit `T`.
pub fn deserialize<T: DeserializeOwned>(value: Value) -> Result<T, Diagnostic> {
    serde_path_to_error::deserialize(ValueDeserializer::<DeserializerError>::new(value))
        .map_err(describe)
}

/// Most unknown keys reported for one document before giving up.
const MAX_UNKNOWN: usize = 50;

/// Like [`deserialize`], but an unknown key doesn't stop the read: it is
/// reported, dropped from `value`, and the read retried. Every typo shows up
/// at once and the rest of the document can still be checked.
///
/// Returns the value when it fits once unknown keys are removed, plus every
/// problem found. Any other mismatch ends the read with no value.
pub fn deserialize_all<T: DeserializeOwned>(mut value: Value) -> (Option<T>, Vec<Diagnostic>) {
    let mut found = Vec::new();
    loop {
        // The clone keeps a copy to retry on; it is cheap next to parsing.
        let attempt = ValueDeserializer::<DeserializerError>::new(value.clone());
        let err = match serde_path_to_error::deserialize(attempt) {
            Ok(v) => return (Some(v), found),
            Err(err) => err,
        };
        let unknown = matches!(err.inner(), DeserializerError::UnknownField(..));
        let d = describe(err);
        let dropped = unknown
            && found.len() < MAX_UNKNOWN
            && d.location
                .path
                .as_ref()
                .is_some_and(|p| remove_at(&mut value, p.segments()));
        found.push(d);
        if !dropped {
            return (None, found);
        }
    }
}

/// Removes the mapping entry at `path`. `false` if the path doesn't lead to one.
fn remove_at(value: &mut Value, path: &[PathSegment]) -> bool {
    let Some((PathSegment::Key(last), parents)) = path.split_last() else {
        return false;
    };
    let mut cur = value;
    for seg in parents {
        let next = match (seg, cur) {
            (PathSegment::Key(k), Value::Map(m)) => m.get_mut(&Value::String(k.clone())),
            (PathSegment::Index(i), Value::Seq(s)) => s.get_mut(*i),
            _ => None,
        };
        let Some(next) = next else { return false };
        cur = next;
    }
    match cur {
        Value::Map(m) => m.remove(&Value::String(last.clone())).is_some(),
        _ => false,
    }
}

/// Same as [`deserialize`], for configs already held as JSON (e.g. node configs).
///
/// # Errors
/// The first place where `value` doesn't fit `T`.
pub fn from_json<T: DeserializeOwned>(value: serde_json::Value) -> Result<T, Diagnostic> {
    let value = serde_value::to_value(value)
        .map_err(|e| Diagnostic::error("This value can't be read.").with_detail(e.to_string()))?;
    deserialize(value)
}

/// Words one path-tracked serde error for humans.
pub fn describe(err: serde_path_to_error::Error<DeserializerError>) -> Diagnostic {
    let path = key_path(err.path());
    let detail = format!("{}: {}", err.path(), err.inner());
    let summary = summary(&path, err.inner());
    Diagnostic::error(summary).with_detail(detail).at_path(path)
}

/// Converts a `serde_path_to_error` path. Enum and unknown segments carry no
/// position in the file, so they are dropped.
fn key_path(path: &serde_path_to_error::Path) -> KeyPath {
    use serde_path_to_error::Segment as S;
    path.iter()
        .filter_map(|seg| match seg {
            S::Seq { index } => Some(PathSegment::Index(*index)),
            S::Map { key } => Some(PathSegment::Key(key.clone())),
            S::Enum { .. } | S::Unknown => None,
        })
        .collect()
}

/// The one-sentence summary for `err` at `path`.
fn summary(path: &KeyPath, err: &DeserializerError) -> String {
    use DeserializerError as E;
    let subject = subject(path);
    match err {
        E::InvalidType(got, want) | E::InvalidValue(got, want) => format!(
            "{subject} must be {}, but it is {}.",
            expected(want),
            unexpected(got)
        ),
        E::InvalidLength(len, want) => {
            format!("{subject} must be {}, but it has {len}.", expected(want))
        }
        E::UnknownVariant(got, allowed) => format!(
            "\"{got}\" is not a valid value for {subject}.{}",
            or_list(got, allowed)
        ),
        E::UnknownField(got, allowed) => format!(
            "Unknown key \"{got}\"{}.{}",
            within(&parent(path)),
            or_list(got, allowed)
        ),
        E::MissingField(field) => format!("Missing \"{field}\"{}.", within(path)),
        E::DuplicateField(field) => format!("\"{field}\" is set twice{}.", within(path)),
        E::Custom(msg) => format!("{subject} is not valid: {msg}."),
    }
}

/// How a path is named in a sentence: its last key in quotes, otherwise the full path.
fn subject(path: &KeyPath) -> String {
    match path.segments().last() {
        Some(PathSegment::Key(k)) => format!("\"{k}\""),
        Some(PathSegment::Index(_)) => format!("\"{path}\""),
        None => "The file".to_owned(),
    }
}

/// `" in links[0]"`, or nothing at the document root.
fn within(path: &KeyPath) -> String {
    if path.is_root() {
        String::new()
    } else {
        format!(" in {path}")
    }
}

/// `path` without its last segment.
fn parent(path: &KeyPath) -> KeyPath {
    let segs = path.segments();
    segs[..segs.len().saturating_sub(1)]
        .iter()
        .cloned()
        .collect()
}

/// A "Did you mean" hint if one candidate is close, otherwise the allowed values.
fn or_list(got: &str, allowed: &[&str]) -> String {
    let hint = suggest::hint(got, allowed.iter().copied());
    if !hint.is_empty() || allowed.is_empty() {
        hint
    } else {
        format!(" Use one of: {}.", allowed.join(", "))
    }
}

/// Plain wording for serde's "expected ..." strings.
fn expected(want: &str) -> String {
    let plain = match want {
        "u8" | "u16" | "u32" | "u64" | "u128" | "usize" => "a whole number of 0 or more",
        "i8" | "i16" | "i32" | "i64" | "i128" | "isize" => "a whole number",
        "f32" | "f64" => "a number",
        "a string" | "string" => "text",
        "a boolean" | "bool" => "true or false",
        "a character" | "char" => "a single character",
        "a sequence" => "a list",
        "a map" | "map" => "a mapping (key: value)",
        "unit" => "empty",
        _ if want.starts_with("struct ") => "a mapping (key: value)",
        _ => {
            return trailing_number(want)
                .filter(|_| {
                    want.starts_with("an array of length") || want.starts_with("a tuple of size")
                })
                .map_or_else(|| want.to_owned(), |n| format!("a list of {n} items"));
        }
    };
    plain.to_owned()
}

/// The number at the end of `s`, e.g. `2` in `"an array of length 2"`.
fn trailing_number(s: &str) -> Option<usize> {
    s.rsplit(' ').next()?.parse().ok()
}

/// Plain wording for the value that was actually found.
fn unexpected(got: &Unexpected) -> String {
    use Unexpected as U;
    match got {
        U::Bool(b) => b.to_string(),
        U::Unsigned(n) => format!("the number {n}"),
        U::Signed(n) => format!("the number {n}"),
        U::Float(n) => format!("the number {n}"),
        U::Char(c) => format!("the character '{c}'"),
        U::Str(s) => format!("the text \"{s}\""),
        U::Bytes(_) => "binary data".to_owned(),
        U::Unit | U::Option => "empty".to_owned(),
        U::Seq => "a list".to_owned(),
        U::Map => "a mapping".to_owned(),
        U::Other(s) => s.clone(),
        U::NewtypeStruct
        | U::Enum
        | U::UnitVariant
        | U::NewtypeVariant
        | U::TupleVariant
        | U::StructVariant => "a different kind of value".to_owned(),
    }
}

/// Plain wording for a whole YAML value's kind, e.g. for a document root.
pub fn value_kind(v: &Value) -> &'static str {
    match v {
        Value::Bool(_) => "true or false",
        Value::U8(_)
        | Value::U16(_)
        | Value::U32(_)
        | Value::U64(_)
        | Value::I8(_)
        | Value::I16(_)
        | Value::I32(_)
        | Value::I64(_)
        | Value::F32(_)
        | Value::F64(_) => "a number",
        Value::Char(_) | Value::String(_) => "text",
        Value::Unit | Value::Option(None) => "empty",
        Value::Option(Some(inner)) | Value::Newtype(inner) => value_kind(inner),
        Value::Seq(_) => "a list",
        Value::Map(_) => "a mapping",
        Value::Bytes(_) => "binary data",
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use serde::Deserialize;

    use super::*;

    /// Small shape with every kind of field the format uses.
    #[derive(Debug, Deserialize)]
    #[serde(deny_unknown_fields)]
    #[allow(dead_code)]
    struct Doc {
        links: Vec<Link>,
        #[serde(default)]
        layout: BTreeMap<String, [f64; 2]>,
        #[serde(default)]
        mode: Option<Mode>,
    }

    /// Nested item.
    #[derive(Debug, Deserialize)]
    #[serde(deny_unknown_fields)]
    #[allow(dead_code)]
    struct Link {
        from: String,
        #[serde(default)]
        port: Option<String>,
        #[serde(default)]
        n: Option<u32>,
        #[serde(default)]
        on: Option<bool>,
    }

    /// Small enum.
    #[derive(Debug, Deserialize)]
    #[serde(rename_all = "snake_case")]
    enum Mode {
        /// a
        Always,
        /// b
        OnSuccess,
    }

    /// Parses YAML into a `Value`, then deserialises `Doc` and returns the problem.
    fn problem(yaml: &str) -> Diagnostic {
        let v: Value = crate::fixtures::yaml(yaml);
        deserialize::<Doc>(v).expect_err("should fail")
    }

    /// Summary and path, as plain strings.
    fn said(yaml: &str) -> (String, String) {
        let d = problem(yaml);
        let path = d.location.path.map(|p| p.to_string()).unwrap_or_default();
        (d.summary, path)
    }

    /// Wrong types name the expected and the actual value plainly.
    #[test]
    fn wrong_types() {
        assert_eq!(
            said("links: [{ from: a, n: many }]"),
            (
                "\"n\" must be a whole number of 0 or more, but it is the text \"many\".".into(),
                "links[0].n".into()
            )
        );
        assert_eq!(
            said("links: [{ from: a, n: -1 }]").0,
            "\"n\" must be a whole number of 0 or more, but it is the number -1."
        );
        assert_eq!(
            said("links: [{ from: a, n: 1.5 }]").0,
            "\"n\" must be a whole number of 0 or more, but it is the number 1.5."
        );
        assert_eq!(
            said("links: [{ from: a, on: 'yes' }]").0,
            "\"on\" must be true or false, but it is the text \"yes\"."
        );
        assert_eq!(
            said("links: {}").0,
            "\"links\" must be a list, but it is a mapping."
        );
        assert_eq!(
            said("links: [5]").0,
            "\"links[0]\" must be a mapping (key: value), but it is the number 5."
        );
        assert_eq!(
            said("links: [{ from: [] }]").0,
            "\"from\" must be text, but it is a list."
        );
        assert_eq!(
            said("links: [{ from: a, port: true }]").0,
            "\"port\" must be text, but it is true."
        );
    }

    /// Lengths, enums, unknown and missing keys read naturally.
    #[test]
    fn keys_values_and_lengths() {
        assert_eq!(
            said("links: []\nlayout: { a: [1] }").0,
            "\"a\" must be a list of 2 items, but it has 1."
        );
        assert_eq!(
            said("links: []\nmode: sometimes"),
            (
                "\"sometimes\" is not a valid value for \"mode\". Use one of: always, on_success."
                    .into(),
                "mode".into()
            )
        );
        assert_eq!(
            said("links: []\nmode: on_sucess").0,
            "\"on_sucess\" is not a valid value for \"mode\". Did you mean \"on_success\"?"
        );
        assert_eq!(
            said("links: [{ from: a, prt: x }]"),
            (
                "Unknown key \"prt\" in links[0]. Did you mean \"port\"?".into(),
                "links[0].prt".into()
            )
        );
        assert_eq!(
            said("lnks: []").0,
            "Unknown key \"lnks\". Did you mean \"links\"?"
        );
        assert_eq!(
            said("links: []\nzzz: 1").0,
            "Unknown key \"zzz\". Use one of: links, layout, mode."
        );
        assert_eq!(
            said("links: [{}]"),
            ("Missing \"from\" in links[0].".into(), "links[0]".into())
        );
        assert_eq!(said("{}").0, "Missing \"links\".");
    }

    /// Unknown keys are all reported and dropped; the rest still loads.
    #[test]
    fn collects_every_unknown_key() {
        let v: Value =
            crate::fixtures::yaml("links: [{ from: a, prt: x }, { from: b, nn: 1 }]\nzzz: 1");
        let (doc, found) = deserialize_all::<Doc>(v);
        assert_eq!(doc.map(|d| d.links.len()), Some(2));
        let paths: Vec<String> = found
            .iter()
            .filter_map(|d| d.location.path.as_ref().map(ToString::to_string))
            .collect();
        assert_eq!(paths, ["links[0].prt", "links[1].nn", "zzz"]);

        // Any other mismatch still ends the read, keeping what was found so far.
        let v: Value = crate::fixtures::yaml("links: [{ from: a, prt: x }, { n: 1 }]");
        let (doc, found) = deserialize_all::<Doc>(v);
        assert!(doc.is_none());
        assert_eq!(found.len(), 2);
        assert!(
            found[1].summary.starts_with("Missing \"from\""),
            "{found:?}"
        );

        let v: Value = crate::fixtures::yaml("links: []");
        assert!(deserialize_all::<Doc>(v).1.is_empty());
    }

    /// `remove_at` only removes mapping entries that exist.
    #[test]
    fn removes_only_existing_keys() {
        let mut v: Value = crate::fixtures::yaml("a: [{ b: 1 }]");
        let key = |k: &str| PathSegment::Key(k.into());
        assert!(!remove_at(&mut v, &[]));
        assert!(!remove_at(&mut v, &[key("a"), PathSegment::Index(0)]));
        assert!(!remove_at(&mut v, &[key("x"), key("b")]));
        assert!(!remove_at(
            &mut v,
            &[key("a"), PathSegment::Index(3), key("b")]
        ));
        assert!(!remove_at(&mut v, &[key("a"), key("b")]));
        assert!(remove_at(
            &mut v,
            &[key("a"), PathSegment::Index(0), key("b")]
        ));
        assert!(!remove_at(
            &mut v,
            &[key("a"), PathSegment::Index(0), key("b")]
        ));
    }

    /// The raw library message stays available as detail.
    #[test]
    fn keeps_raw_detail() {
        let d = problem("links: [{ from: a, n: x }]");
        assert!(
            d.detail
                .as_deref()
                .is_some_and(|s| s.starts_with("links[0].n: ")),
            "{d:?}"
        );
        assert!(d.is_error());
    }

    /// Wording helpers cover the cases real configs can hit.
    #[test]
    fn wording_helpers() {
        assert_eq!(expected("i64"), "a whole number");
        assert_eq!(expected("f64"), "a number");
        assert_eq!(expected("a character"), "a single character");
        assert_eq!(expected("unit"), "empty");
        assert_eq!(expected("struct X"), "a mapping (key: value)");
        assert_eq!(expected("a tuple of size 3"), "a list of 3 items");
        assert_eq!(expected("something odd 3"), "something odd 3");
        assert_eq!(unexpected(&Unexpected::Char('x')), "the character 'x'");
        assert_eq!(unexpected(&Unexpected::Bytes(vec![])), "binary data");
        assert_eq!(unexpected(&Unexpected::Unit), "empty");
        assert_eq!(unexpected(&Unexpected::Other("x".into())), "x");
        assert_eq!(unexpected(&Unexpected::Enum), "a different kind of value");
        assert_eq!(subject(&KeyPath::root()), "The file");
        assert_eq!(or_list("x", &[]), "");
        let custom = summary(
            &KeyPath::root().key("a"),
            &DeserializerError::Custom("bad".into()),
        );
        assert_eq!(custom, "\"a\" is not valid: bad.");
        let dup = summary(&KeyPath::root(), &DeserializerError::DuplicateField("a"));
        assert_eq!(dup, "\"a\" is set twice.");
    }

    /// JSON input goes through the same wording and paths.
    #[test]
    fn reads_json_values() {
        let d = from_json::<Doc>(serde_json::json!({ "links": [{ "from": "a", "n": "x" }] }))
            .expect_err("bad");
        assert_eq!(
            d.location.path.map(|p| p.to_string()).as_deref(),
            Some("links[0].n")
        );
        let ok = from_json::<Doc>(serde_json::json!({ "links": [] })).expect("ok");
        assert!(ok.links.is_empty());
    }

    /// Value kinds are named the same way as in summaries.
    #[test]
    fn names_value_kinds() {
        assert_eq!(value_kind(&Value::Unit), "empty");
        assert_eq!(value_kind(&Value::Seq(vec![])), "a list");
        assert_eq!(value_kind(&Value::String("x".into())), "text");
        assert_eq!(value_kind(&Value::U8(1)), "a number");
        assert_eq!(value_kind(&Value::Bool(true)), "true or false");
        assert_eq!(value_kind(&Value::Map(BTreeMap::new())), "a mapping");
        assert_eq!(value_kind(&Value::Bytes(vec![])), "binary data");
        assert_eq!(
            value_kind(&Value::Option(Some(Box::new(Value::Seq(vec![]))))),
            "a list"
        );
    }
}
