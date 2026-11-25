//! Source condition trees to Smeltd conditions (`all` / `any` / `not` /
//! leaves).
//!
//! The source evaluates a list of conditions left to right, each joined to
//! the result so far by its own operator (`AND`, `OR`, `AND NOT`, `OR NOT`,
//! `XOR`), so `a OR b AND c` means `(a OR b) AND c`. Constant parts (the
//! `TRUE` function, a leaf without a field) are folded away while building.
//!
//! One difference stays: Smeltd never matches a comparison against an empty
//! field, where the source compares empty values as smallest.

use serde_json::{Map, Value, json};

use crate::fields;

/// The source writes date values in conditions with this mask.
const VALUE_DATE_MASK: &str = "yyyy/MM/dd HH:mm:ss.SSS";

/// A condition being built: a known constant or a Smeltd condition.
#[derive(Debug, Clone, PartialEq)]
pub enum Cond {
    /// Always true.
    True,
    /// Always false.
    False,
    /// A Smeltd condition mapping.
    Expr(Value),
}

impl Cond {
    /// The negation, folding constants and double `not`.
    fn not(self) -> Self {
        match self {
            Self::True => Self::False,
            Self::False => Self::True,
            Self::Expr(v) => match v {
                Value::Object(mut m) if m.len() == 1 && m.contains_key("not") => {
                    Self::Expr(m.remove("not").unwrap_or_default())
                }
                v => Self::Expr(json!({ "not": v })),
            },
        }
    }

    /// `self AND other`, merging nested `all` lists.
    fn and(self, other: Self) -> Self {
        match (self, other) {
            (Self::False, _) | (_, Self::False) => Self::False,
            (Self::True, x) | (x, Self::True) => x,
            (Self::Expr(a), Self::Expr(b)) => Self::Expr(join("all", a, b)),
        }
    }

    /// `self OR other`, merging nested `any` lists.
    fn or(self, other: Self) -> Self {
        match (self, other) {
            (Self::True, _) | (_, Self::True) => Self::True,
            (Self::False, x) | (x, Self::False) => x,
            (Self::Expr(a), Self::Expr(b)) => Self::Expr(join("any", a, b)),
        }
    }

    /// `self XOR other` as `(a and not b) or (not a and b)`.
    fn xor(self, other: Self) -> Self {
        let left = self.clone().and(other.clone().not());
        let right = self.not().and(other);
        left.or(right)
    }
}

/// `{ key: [a..., b...] }`, flattening either side that is already a
/// `key` group.
fn join(key: &str, a: Value, b: Value) -> Value {
    let mut list = Vec::new();
    for v in [a, b] {
        match v {
            Value::Object(mut m) if m.len() == 1 && m.contains_key(key) => {
                if let Some(Value::Array(items)) = m.remove(key) {
                    list.extend(items);
                }
            }
            v => list.push(v),
        }
    }
    json!({ key: list })
}

/// Converts the `<condition>` element `n`.
///
/// # Errors
/// A plain sentence when a part has no counterpart (e.g. a text test against
/// another field, an unknown function).
pub fn convert(n: roxmltree::Node<'_, '_>) -> Result<Cond, String> {
    let negated = crate::xml::flag(n, "negated");
    let subs: Vec<_> = crate::xml::child(n, "conditions")
        .map(|list| crate::xml::children(list, "condition").collect())
        .unwrap_or_default();
    if subs.is_empty() {
        let left = crate::xml::trimmed(n, "leftvalue");
        let function = crate::xml::trimmed(n, "function").unwrap_or("=");
        if function == "TRUE" {
            return Ok(if negated { Cond::False } else { Cond::True });
        }
        // The source gives false for a leaf without a field, negated or not.
        let Some(left) = left else {
            return Ok(Cond::False);
        };
        let leaf = leaf(n, left, function)?;
        return Ok(if negated { leaf.not() } else { leaf });
    }
    let mut acc: Option<Cond> = None;
    for s in subs {
        let c = convert(s)?;
        acc = Some(match acc {
            None => c,
            Some(a) => match crate::xml::trimmed(s, "operator").unwrap_or("AND") {
                "OR" => a.or(c),
                "AND NOT" => a.and(c.not()),
                "OR NOT" => a.or(c.not()),
                "XOR" => a.xor(c),
                _ => a.and(c),
            },
        });
    }
    let c = acc.unwrap_or(Cond::False);
    Ok(if negated { c.not() } else { c })
}

/// One comparison on `field` with the source function name `function`.
fn leaf(n: roxmltree::Node<'_, '_>, field: &str, function: &str) -> Result<Cond, String> {
    let other = crate::xml::trimmed(n, "rightvalue");
    let exact = crate::xml::child(n, "value");
    let is_null = exact.is_none_or(|v| crate::xml::flag(v, "isnull"));
    let value = exact.and_then(|v| crate::xml::text(v, "text"));
    let value_type = exact.and_then(|v| crate::xml::trimmed(v, "type"));
    let mut m = Map::new();
    m.insert("field".into(), field.into());
    let op = match function {
        "IS NULL" => "is_null",
        "IS NOT NULL" => "is_not_null",
        "=" | "<>" | "<" | "<=" | ">" | ">=" => {
            match (other, value.filter(|_| !is_null)) {
                (Some(o), _) => {
                    m.insert("other".into(), o.into());
                }
                (None, Some(v)) => {
                    m.insert("value".into(), v.into());
                    if matches!(value_type, Some("Date" | "Timestamp")) {
                        let (mask, _) = fields::date_mask(VALUE_DATE_MASK);
                        m.insert("format".into(), json!({ "mask": mask }));
                    }
                }
                (None, None) => {
                    return empty_compare(field, function);
                }
            }
            match function {
                "=" => "eq",
                "<>" => "ne",
                "<" => "lt",
                "<=" => "le",
                ">" => "gt",
                _ => "ge",
            }
        }
        "REGEXP" | "LIKE" | "CONTAINS" | "STARTS WITH" | "ENDS WITH" | "IN LIST" => {
            if other.is_some() {
                return Err(format!(
                    "the test \"{function}\" on field \"{field}\" compares with another field, which Smeltd can't do yet."
                ));
            }
            let Some(v) = value.filter(|_| !is_null) else {
                // The source gives false without a value to test against.
                return Ok(Cond::False);
            };
            match function {
                "REGEXP" => {
                    m.insert("value".into(), format!("^(?:{v})$").into());
                    "matches"
                }
                "LIKE" => {
                    let re = v.replace('%', ".*").replace('?', ".");
                    m.insert("value".into(), format!("^(?:{re})$").into());
                    "matches"
                }
                "CONTAINS" => text_op(&mut m, v, "contains"),
                "STARTS WITH" => text_op(&mut m, v, "starts_with"),
                "ENDS WITH" => text_op(&mut m, v, "ends_with"),
                _ => {
                    m.insert("value".into(), in_list(v).into());
                    "in"
                }
            }
        }
        other => return Err(format!("the test \"{other}\" has no counterpart.")),
    };
    m.insert("op".into(), op.into());
    Ok(Cond::Expr(Value::Object(m)))
}

/// Sets `value` to `v` and returns `op`, for the text tests.
fn text_op(m: &mut Map<String, Value>, v: &str, op: &'static str) -> &'static str {
    m.insert("value".into(), v.into());
    op
}

/// A comparison with an empty value: `=` and `<>` become null tests, the
/// order tests have no meaning.
fn empty_compare(field: &str, function: &str) -> Result<Cond, String> {
    let op = match function {
        "=" => "is_null",
        "<>" => "is_not_null",
        _ => {
            return Err(format!(
                "the test \"{function}\" on field \"{field}\" compares with an empty value."
            ));
        }
    };
    Ok(Cond::Expr(json!({ "field": field, "op": op })))
}

/// Values of an `IN LIST` test: split on `;`, `\` escapes the next
/// character.
fn in_list(v: &str) -> Vec<String> {
    let mut out = vec![String::new()];
    let mut chars = v.chars();
    while let Some(c) = chars.next() {
        match c {
            '\\' => {
                if let (Some(n), Some(last)) = (chars.next(), out.last_mut()) {
                    last.push(n);
                }
            }
            ';' => out.push(String::new()),
            c => {
                if let Some(last) = out.last_mut() {
                    last.push(c);
                }
            }
        }
    }
    out
}

#[cfg(test)]
#[path = "condition_tests.rs"]
mod tests;
