//! Converters of the nodes that compute values from fields: `calculator`,
//! and the grouping nodes `group_by` and `memory_group_by`.

use serde_json::{Map, Value};

use super::shape::field_names;
use crate::convert::Ctx;
use crate::{vars, xml};

/// `group_by` (input sorted on the group fields): see [`grouping`].
pub fn group_by(c: &mut Ctx<'_, '_>) {
    if c.flag("all_rows") {
        return c.give_up("it passes every record on with the group values added.");
    }
    if c.flag("add_linenr") {
        return c.give_up("it numbers the records within each group.");
    }
    grouping(c);
}

/// `memory_group_by` (input in any order): see [`grouping`].
pub fn memory_group_by(c: &mut Ctx<'_, '_>) {
    grouping(c);
}

/// The group fields and one aggregate per source field. An aggregate with
/// no counterpart makes the step a placeholder: leaving it out would drop
/// a field.
fn grouping(c: &mut Ctx<'_, '_>) {
    let group = field_names(c.node, "group", "field");
    let mut out = Vec::new();
    let mut counts = false;
    if let Some(list) = xml::child(c.node, "fields") {
        for f in xml::children(list, "field") {
            let Some(name) = xml::trimmed(f, "aggregate") else {
                continue;
            };
            let raw = xml::trimmed(f, "type").unwrap_or_default();
            let Some((op, note)) = aggregate(raw) else {
                return c.give_up(&format!(
                    "aggregate \"{name}\" computes \"{raw}\", which has no counterpart."
                ));
            };
            counts |= matches!(op, "count" | "count_distinct" | "count_rows");
            if let Some(note) = note {
                c.changed("type", &format!("aggregate \"{name}\": {note}"), Some(raw));
            }
            let mut m = Map::new();
            m.insert("name".into(), name.into());
            m.insert("op".into(), op.into());
            if op != "count_rows" {
                let Some(subject) = xml::trimmed(f, "subject") else {
                    return c.give_up(&format!("aggregate \"{name}\" names no field."));
                };
                m.insert("field".into(), subject.into());
            }
            if raw.eq_ignore_ascii_case("CONCAT_STRING") {
                // The source joins with nothing between when no separator is set.
                let sep = xml::text(f, "valuefield").map_or_else(String::new, vars::rewrite);
                m.insert("separator".into(), sep.into());
            }
            out.push(Value::Object(m));
        }
    }
    if out.is_empty() {
        return c.give_up("it computes no aggregates.");
    }
    let one_row = match c.trimmed("give_back_row") {
        Some(v) => v.eq_ignore_ascii_case("y"),
        None => counts,
    };
    if one_row {
        c.changed(
            "give_back_row",
            "no input sends no record, not one record of empty counts",
            None,
        );
    }
    if c.flag("ignore_aggregate") {
        c.dropped("ignore_aggregate", "every aggregate is computed.");
    }
    if !group.is_empty() {
        c.set("group", group);
    }
    c.set("aggregates", out);
}

/// Smeltd `op` for a source aggregate code, with a note when the result
/// can differ. `None` when there is no counterpart.
fn aggregate(raw: &str) -> Option<(&'static str, Option<&'static str>)> {
    const NULLS: &str = "nulls are skipped";
    Some(match raw.to_ascii_uppercase().as_str() {
        "SUM" => ("sum", None),
        "AVERAGE" => ("average", None),
        "MEDIAN" => ("median", None),
        "MIN" => ("min", None),
        "MAX" => ("max", None),
        "COUNT_ALL" => ("count", None),
        "COUNT_DISTINCT" => ("count_distinct", None),
        "COUNT_ANY" => ("count_rows", None),
        "CONCAT_COMMA" | "CONCAT_STRING" => ("concat", None),
        "FIRST" => ("first", None),
        "LAST" => ("last", None),
        "FIRST_INCL_NULL" => ("first", Some(NULLS)),
        "LAST_INCL_NULL" => ("last", Some(NULLS)),
        "STD_DEV" => (
            "std_dev",
            Some("the sample standard deviation is computed, not the population one"),
        ),
        "STD_DEV_SAMPLE" => ("std_dev", None),
        _ => return None,
    })
}

/// `calculator`: one `{ name, op, a, b, digits, remove }` per source
/// calculation. A calculation with no counterpart makes the step a
/// placeholder.
pub fn calculator(c: &mut Ctx<'_, '_>) {
    let mut out = Vec::new();
    let mut typed = false;
    for f in xml::children(c.node, "calculation") {
        let Some(name) = xml::trimmed(f, "field_name") else {
            continue;
        };
        let raw = xml::trimmed(f, "calc_type").unwrap_or_default();
        let a = xml::trimmed(f, "field_a");
        let b = xml::trimmed(f, "field_b");
        let calc = match calculation(raw, a, b) {
            Ok(calc) => calc,
            Err(why) => return c.give_up(&format!("calculation \"{name}\" {why}")),
        };
        if let Some(note) = calc.note {
            c.changed(
                "calc_type",
                &format!("calculation \"{name}\": {note}"),
                Some(raw),
            );
        }
        let mut m = Map::new();
        m.insert("name".into(), name.into());
        m.insert("op".into(), calc.op.into());
        m.insert("a".into(), calc.a.into());
        if let Some(b) = calc.b {
            m.insert("b".into(), b.into());
        }
        if let Some(d) = calc.digits {
            m.insert("digits".into(), d.into());
        }
        if xml::flag(f, "remove") {
            m.insert("remove".into(), true.into());
        }
        typed |= xml::trimmed(f, "value_type").is_some_and(|t| t != "None")
            || xml::trimmed(f, "conversion_mask").is_some();
        out.push(Value::Object(m));
    }
    if out.is_empty() {
        return c.give_up("it computes no fields.");
    }
    if typed {
        c.changed(
            "value_type",
            "each result keeps the type its operation gives",
            None,
        );
    }
    c.set("fields", out);
}

/// One converted calculation.
#[derive(Debug, PartialEq)]
struct Calc<'a> {
    /// Smeltd op.
    op: &'static str,
    /// First operand field.
    a: &'a str,
    /// Second operand field.
    b: Option<&'a str>,
    /// Digits of `round`.
    digits: Option<i8>,
    /// How the result can differ from the source.
    note: Option<&'static str>,
}

/// The Smeltd calculation for source code `raw` over fields `a` and `b`.
///
/// # Errors
/// The rest of the sentence "calculation X ..." when there is no
/// counterpart or an operand is missing.
fn calculation<'a>(raw: &str, a: Option<&'a str>, b: Option<&'a str>) -> Result<Calc<'a>, String> {
    let code = raw.to_ascii_uppercase();
    /// Ops reading only `a`, ops reading `a` then `b`, and `b` then `a`.
    enum Shape {
        /// `a` only.
        Unary,
        /// `a` and `b`.
        Binary,
        /// `b` and `a`, swapped.
        Swapped,
        /// `a` twice.
        Square,
    }
    let (op, shape, digits, note) = match code.as_str() {
        "COPY_FIELD" => ("copy", Shape::Unary, None, None),
        "ADD" => ("add", Shape::Binary, None, None),
        "SUBTRACT" => ("sub", Shape::Binary, None, None),
        "MULTIPLY" => ("mul", Shape::Binary, None, None),
        "DIVIDE" => (
            "div",
            Shape::Binary,
            None,
            Some("two whole numbers give a number with decimals"),
        ),
        "SQUARE" => ("mul", Shape::Square, None, None),
        "REMAINDER" => ("rem", Shape::Binary, None, None),
        "ROUND_1" => (
            "round",
            Shape::Unary,
            Some(0),
            Some("negative halves round away from zero, not up"),
        ),
        "ROUND_STD_1" => ("round", Shape::Unary, Some(0), None),
        "ABS" => ("abs", Shape::Unary, None, None),
        "ADD_DAYS" => ("add_days", Shape::Binary, None, None),
        "YEAR_OF_DATE" => ("year", Shape::Unary, None, None),
        "MONTH_OF_DATE" => ("month", Shape::Unary, None, None),
        "DAY_OF_MONTH" => ("day", Shape::Unary, None, None),
        // The source counts days from B to A.
        "DATE_DIFF" => ("days_between", Shape::Swapped, None, None),
        "" => return Err("has no operation.".into()),
        _ => return Err(format!("uses \"{raw}\", which has no counterpart.")),
    };
    let a = a.ok_or("names no field A.")?;
    let need_b = || b.ok_or("names no field B.");
    let (a, b) = match shape {
        Shape::Unary => (a, None),
        Shape::Binary => (a, Some(need_b()?)),
        Shape::Swapped => (need_b()?, Some(a)),
        Shape::Square => (a, Some(a)),
    };
    Ok(Calc {
        op,
        a,
        b,
        digits,
        note,
    })
}

#[cfg(test)]
#[path = "compute_tests.rs"]
mod tests;
