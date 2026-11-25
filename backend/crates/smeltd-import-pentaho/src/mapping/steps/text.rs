//! Converters of the nodes that change field values in place: `if_null`,
//! `null_if`, `value_mapper`, `string_operations` and `replace_in_string`.

use serde_json::{Map, Value};

use crate::convert::Ctx;
use crate::{fields, vars, xml};

/// `if_null`: per-field fill values. Filling by type or every field at once
/// has no counterpart, since each entry names its field.
pub fn if_null(c: &mut Ctx<'_, '_>) {
    if !c.flag("selectFields") {
        let why = if c.flag("selectValuesType") {
            "it fills nulls by field type, and each entry names its field."
        } else {
            "it fills nulls of every field, and each entry names its field."
        };
        return c.give_up(why);
    }
    let mut out = Vec::new();
    if let Some(list) = xml::child(c.node, "fields") {
        for f in xml::children(list, "field") {
            let Some(name) = xml::trimmed(f, "name") else {
                continue;
            };
            let value = if xml::flag(f, "set_empty_string") {
                String::new()
            } else if let Some(v) = xml::text(f, "value") {
                vars::rewrite(v)
            } else {
                c.dropped("fields", &format!("\"{name}\" has no fill value."));
                continue;
            };
            out.push(field_value(c, name, value, xml::text(f, "mask")));
        }
    }
    if out.is_empty() {
        return c.give_up("it fills no fields.");
    }
    c.set("fields", out);
}

/// `null_if`: per-field values that become null.
pub fn null_if(c: &mut Ctx<'_, '_>) {
    let mut out = Vec::new();
    if let Some(list) = xml::child(c.node, "fields") {
        for f in xml::children(list, "field") {
            let Some(name) = xml::trimmed(f, "name") else {
                continue;
            };
            let Some(v) = xml::text(f, "value") else {
                c.dropped("fields", &format!("\"{name}\" has no value to compare."));
                continue;
            };
            out.push(field_value(c, name, vars::rewrite(v), None));
        }
    }
    if out.is_empty() {
        return c.give_up("it checks no fields.");
    }
    c.set("fields", out);
}

/// One `{ field, value, format }` entry; mask problems become findings.
fn field_value(c: &mut Ctx<'_, '_>, name: &str, value: String, mask: Option<&str>) -> Value {
    let mut m = Map::new();
    m.insert("field".into(), name.into());
    m.insert("value".into(), value.into());
    let mut notes = Vec::new();
    if let Some(fmt) = fields::format(mask, None, None, &mut notes) {
        m.insert("format".into(), fmt);
    }
    for n in notes {
        c.changed("mask", &n, None);
    }
    Value::Object(m)
}

/// `value_mapper`: the field, the pairs, the output field and the value of
/// unmatched records. A pair without a source value maps nulls.
pub fn value_mapper(c: &mut Ctx<'_, '_>) {
    let Some(field) = c.trimmed("field_to_use") else {
        return c.give_up("it names no field to map.");
    };
    let mut pairs: Vec<Value> = Vec::new();
    let mut seen: Vec<String> = Vec::new();
    let mut null_to: Option<String> = None;
    if let Some(list) = xml::child(c.node, "fields") {
        for f in xml::children(list, "field") {
            let to = xml::text(f, "target_value").unwrap_or_default().to_owned();
            match xml::text(f, "source_value") {
                None if null_to.is_none() => null_to = Some(to),
                None => {}
                Some(from) if seen.iter().any(|s| s == from) => c.changed(
                    "fields",
                    &format!("\"{from}\" is mapped twice, so the first pair is kept"),
                    None,
                ),
                Some(from) => {
                    seen.push(from.to_owned());
                    pairs.push(serde_json::json!({ "from": from, "to": to }));
                }
            }
        }
    }
    if pairs.is_empty() {
        return c.give_up("it has no value pairs.");
    }
    c.set("field", field);
    c.set("map", pairs);
    let default = c.text("non_match_default");
    if let Some(out) = c.trimmed("target_field").filter(|t| *t != field) {
        c.set("out", out);
        if default.is_none() {
            c.changed(
                "non_match_default",
                "unmatched values are copied into the new field instead of left empty",
                None,
            );
        }
    }
    if let Some(d) = default {
        c.set("default", d);
    }
    if let Some(n) = null_to {
        c.set("null_to", n);
    }
}

/// `string_operations`: trim, case, pad and digits per field. XML/HTML
/// escaping and removing special characters have no counterpart.
pub fn string_operations(c: &mut Ctx<'_, '_>) {
    let mut out = Vec::new();
    if let Some(list) = xml::child(c.node, "fields") {
        for f in xml::children(list, "field") {
            if let Some(ops) = field_ops(c, f) {
                out.push(ops);
            }
        }
    }
    if out.is_empty() {
        return c.give_up("it changes no fields.");
    }
    c.set("fields", out);
}

/// Operations of one source field entry, `None` when it changes nothing.
fn field_ops(c: &mut Ctx<'_, '_>, f: roxmltree::Node<'_, '_>) -> Option<Value> {
    let field = xml::trimmed(f, "in_stream_name")?;
    let code = |name: &str| xml::trimmed(f, name).map(str::to_ascii_lowercase);
    let mut m = Map::new();
    m.insert("field".into(), field.into());
    if let Some(o) = xml::trimmed(f, "out_stream_name").filter(|o| *o != field) {
        m.insert("out".into(), o.into());
    }
    if let Some(t) = code("trim_type").filter(|t| matches!(t.as_str(), "left" | "right" | "both")) {
        m.insert("trim".into(), t.into());
    }
    if let Some(d) = code("digits") {
        match d.as_str() {
            "digits_only" => m.insert("digits".into(), "only".into()),
            "remove_digits" => m.insert("digits".into(), "remove".into()),
            _ => None,
        };
    }
    // Capitalising words runs after the case change, so it wins.
    if code("init_cap").as_deref() == Some("yes") {
        m.insert("case".into(), "title".into());
    } else if let Some(u) = code("lower_upper").filter(|u| matches!(u.as_str(), "lower" | "upper"))
    {
        m.insert("case".into(), u.into());
    }
    if let Some(side) = code("padding_type").filter(|p| matches!(p.as_str(), "left" | "right"))
        && let Some(pad) = pad(c, field, f, &side)
    {
        if m.contains_key("digits") {
            c.changed(
                "digits",
                &format!("digits of \"{field}\" are changed before padding, not after"),
                None,
            );
        }
        m.insert("pad".into(), pad);
    }
    for (setting, what) in [
        ("mask_xml", "escaping is not applied"),
        ("remove_special_characters", "special characters are kept"),
    ] {
        if code(setting).is_some_and(|v| v != "none") {
            c.dropped(setting, &format!("{what} for \"{field}\"."));
        }
    }
    (m.len() > 1 + usize::from(m.contains_key("out"))).then_some(Value::Object(m))
}

/// The `pad` mapping of one field, `None` (with a finding) when the length
/// or filler doesn't fit.
fn pad(c: &mut Ctx<'_, '_>, field: &str, f: roxmltree::Node<'_, '_>, side: &str) -> Option<Value> {
    let len = xml::trimmed(f, "pad_len");
    let with = xml::text(f, "pad_char").filter(|w| !w.is_empty());
    let n = len.and_then(|l| l.parse::<u32>().ok()).filter(|n| *n >= 1);
    match (n, with) {
        (Some(n), Some(w)) => Some(serde_json::json!({ "length": n, "with": w, "side": side })),
        _ => {
            c.dropped(
                "pad_len",
                &format!("\"{field}\" has no fixed pad length and filler, so it is not padded."),
            );
            None
        }
    }
}

/// `replace_in_string`: rules grouped by field and output field, in order.
/// Replacing with another field's value has no counterpart.
pub fn replace_in_string(c: &mut Ctx<'_, '_>) {
    let mut groups: Vec<(String, Option<String>, Vec<Value>)> = Vec::new();
    if let Some(list) = xml::child(c.node, "fields") {
        for f in xml::children(list, "field") {
            let Some(field) = xml::trimmed(f, "in_stream_name") else {
                continue;
            };
            if xml::trimmed(f, "replace_field_by_string").is_some() {
                return c.give_up("it replaces with the value of another field.");
            }
            let Some(search) = xml::text(f, "replace_string") else {
                continue;
            };
            let out = xml::trimmed(f, "out_stream_name")
                .filter(|o| *o != field)
                .map(str::to_owned);
            let rule = rule(c, f, search);
            match groups.iter_mut().find(|(g, o, _)| g == field && *o == out) {
                Some((_, _, rules)) => rules.push(rule),
                None => groups.push((field.to_owned(), out, vec![rule])),
            }
        }
    }
    if groups.is_empty() {
        return c.give_up("it replaces nothing.");
    }
    let out: Vec<Value> = groups
        .into_iter()
        .map(|(field, out, rules)| {
            let mut m = Map::new();
            m.insert("field".into(), field.into());
            if let Some(o) = out {
                m.insert("out".into(), o.into());
            }
            m.insert("rules".into(), rules.into());
            Value::Object(m)
        })
        .collect();
    c.set("fields", out);
}

/// One `{ search, with, regex, whole_word, ignore_case }` rule.
fn rule(c: &mut Ctx<'_, '_>, f: roxmltree::Node<'_, '_>, search: &str) -> Value {
    let yes = |name: &str| {
        xml::trimmed(f, name).is_some_and(|v| {
            ["y", "yes", "true"]
                .iter()
                .any(|y| v.eq_ignore_ascii_case(y))
        })
    };
    let regex = yes("use_regex");
    let with = if xml::flag(f, "set_empty_string") {
        String::new()
    } else {
        xml::text(f, "replace_by_string")
            .unwrap_or_default()
            .to_owned()
    };
    let with = if regex {
        vars::rewrite(&with)
    } else {
        plain_replacement(c, &vars::rewrite(&with))
    };
    let mut m = Map::new();
    m.insert("search".into(), vars::rewrite(search).into());
    m.insert("with".into(), with.into());
    if regex {
        m.insert("regex".into(), true.into());
    }
    if yes("whole_word") {
        m.insert("whole_word".into(), true.into());
    }
    // Missing means no: matching ignores case unless told otherwise.
    if !yes("case_sensitive") {
        m.insert("ignore_case".into(), true.into());
    }
    Value::Object(m)
}

/// A plain replacement as it was meant: the source reads `\x` as `x` even
/// in plain mode; a `$` there can only be a literal one.
fn plain_replacement(c: &mut Ctx<'_, '_>, with: &str) -> String {
    let mut out = String::with_capacity(with.len());
    let mut chars = with.chars();
    let mut dollar = false;
    while let Some(ch) = chars.next() {
        match ch {
            '\\' => out.extend(chars.next()),
            '$' => {
                // `${NAME}` here is a run-time reference, not a group.
                dollar |= !chars.as_str().starts_with('{');
                out.push(ch);
            }
            _ => out.push(ch),
        }
    }
    if dollar {
        c.changed(
            "replace_by_string",
            "\"$\" in a plain replacement is taken literally",
            Some(with),
        );
    }
    out
}

#[cfg(test)]
#[path = "text_tests.rs"]
mod tests;
