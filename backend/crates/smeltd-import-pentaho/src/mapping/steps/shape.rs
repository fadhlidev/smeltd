//! Converters of the nodes that add, pick, order or split fields:
//! `add_constants`, `add_sequence`, `concat_fields`, `select_values`,
//! `sort`, `split_fields` and the two unique-rows nodes.

use serde_json::{Map, Value};

use crate::convert::Ctx;
use crate::{fields, xml};

/// `add_constants`: one typed field per source field, read like the
/// constant fields of `generate_records`.
pub fn add_constants(c: &mut Ctx<'_, '_>) {
    let mut out = Vec::new();
    let mut notes = Vec::new();
    if let Some(list) = xml::child(c.node, "fields") {
        for f in xml::children(list, "field") {
            if let Some(field) = super::constant_field(f, &mut notes) {
                out.push(field);
            }
        }
    }
    for n in notes {
        c.changed("fields", &n, None);
    }
    if out.is_empty() {
        return c.give_up("it adds no fields.");
    }
    c.set("fields", out);
}

/// `add_sequence`: the counter field, start, step and the value after
/// which counting starts again. Database sequences have no counterpart.
pub fn add_sequence(c: &mut Ctx<'_, '_>) {
    if c.flag("use_database") {
        return c.give_up("it reads its numbers from a database sequence.");
    }
    let Some(field) = c.trimmed("valuename") else {
        return c.give_up("it names no field for the numbers.");
    };
    c.set("field", field);
    if c.trimmed("counter_name").is_some() {
        c.dropped(
            "counter_name",
            "each node counts on its own; a counter can't be shared.",
        );
    }
    let start = c.whole("start_at");
    let step = c.whole("increment_by");
    let end = c.whole("max_value");
    // Counting down never passes a maximum, so the source never restarts.
    let down = step.as_ref().and_then(Value::as_i64).is_some_and(|s| s < 0);
    for (key, v) in [("start", start), ("step", step)] {
        if let Some(v) = v {
            c.set(key, v);
        }
    }
    if let Some(end) = end.filter(|_| !down) {
        c.set("end", end);
    }
}

/// `concat_fields`: the target field, the joined fields and the separator.
pub fn concat_fields(c: &mut Ctx<'_, '_>) {
    let target = xml::path_text(c.node, &["ConcatFields", "targetFieldName"]);
    let names = field_names(c.node, "fields", "field");
    let Some(target) = target else {
        return c.give_up("it names no target field.");
    };
    if names.is_empty() {
        return c.give_up("it joins no fields.");
    }
    c.set("target", target);
    c.set("fields", names);
    if let Some(sep) = c.string("separator") {
        c.set("separator", sep);
    }
    if c.trimmed("enclosure").is_some() && c.flag("enclosure_forced") {
        c.dropped("enclosure", "values are joined without quotes.");
    }
    if let Some(list) = xml::child(c.node, "fields") {
        let formatted = xml::children(list, "field").any(|f| {
            xml::trimmed(f, "format").is_some()
                || xml::trimmed(f, "trim_type").is_some_and(|t| t != "none")
                || xml::trimmed(f, "length").is_some_and(|l| l != "-1")
        });
        if formatted {
            c.dropped(
                "fields",
                "per-field format, trim and length are not applied; values are joined as shown.",
            );
        }
    }
    if xml::path_text(c.node, &["ConcatFields", "removeSelectedFields"])
        .is_some_and(|f| f.eq_ignore_ascii_case("y"))
    {
        c.dropped("removeSelectedFields", "the joined fields are kept.");
    }
}

/// `select_values`: picked fields (renamed, retyped by the metadata
/// entries), the rest flag and the removed fields.
pub fn select_values(c: &mut Ctx<'_, '_>) {
    let Some(list) = xml::child(c.node, "fields") else {
        return c.give_up("it changes no fields.");
    };
    let mut picks: Vec<Map<String, Value>> = Vec::new();
    for f in xml::children(list, "field") {
        let Some(name) = xml::trimmed(f, "name") else {
            continue;
        };
        let mut m = Map::new();
        m.insert("name".into(), name.into());
        if let Some(r) = xml::trimmed(f, "rename").filter(|r| *r != name) {
            m.insert("rename".into(), r.into());
        }
        if sized(f, "length") || sized(f, "precision") {
            c.dropped("length", "field length and precision are not kept.");
        }
        picks.push(m);
    }
    let selected = !picks.is_empty();
    let keep_rest = !selected || xml::flag(list, "select_unspecified");
    let mut moved = false;
    for meta in xml::children(list, "meta") {
        let Some(name) = xml::trimmed(meta, "name") else {
            continue;
        };
        let at = picks.iter().position(|p| output_name(p) == name);
        let at = match at {
            Some(i) => i,
            None if keep_rest => {
                let mut m = Map::new();
                m.insert("name".into(), name.into());
                picks.push(m);
                moved = true;
                picks.len() - 1
            }
            None => continue,
        };
        apply_meta(c, &mut picks[at], meta);
    }
    if moved {
        c.changed(
            "meta",
            "fields with changed metadata come before the other fields",
            None,
        );
    }
    let outputs: Vec<String> = picks.iter().map(|p| output_name(p).to_owned()).collect();
    let mut remove: Vec<String> = Vec::new();
    for n in field_names(c.node, "fields", "remove") {
        if outputs.contains(&n) || picks.iter().any(|p| p["name"] == n.as_str()) {
            c.dropped("remove", &format!("\"{n}\" is also picked, so it is kept."));
        } else if !remove.contains(&n) {
            remove.push(n);
        }
    }
    if picks.is_empty() && remove.is_empty() {
        return c.give_up("it changes no fields.");
    }
    if !picks.is_empty() {
        c.set(
            "fields",
            picks.into_iter().map(Value::Object).collect::<Vec<_>>(),
        );
        if keep_rest {
            c.set("keep_rest", true);
        }
    }
    if !remove.is_empty() {
        c.set("remove", remove);
    }
}

/// Folds one metadata entry (rename, type, format, scale) into `pick`.
fn apply_meta(c: &mut Ctx<'_, '_>, pick: &mut Map<String, Value>, meta: roxmltree::Node<'_, '_>) {
    let current = output_name(pick).to_owned();
    if let Some(r) = xml::trimmed(meta, "rename").filter(|r| *r != current) {
        pick.insert("rename".into(), r.into());
    }
    let raw = xml::trimmed(meta, "type").filter(|t| !matches!(*t, "-" | "None"));
    let ty = match raw.map(|t| fields::value_type(Some(t))) {
        None => None,
        Some(Some(t)) => Some(t),
        Some(None) => {
            c.changed(
                "meta",
                &format!("type of \"{current}\" has no counterpart and is kept"),
                raw,
            );
            None
        }
    };
    if let Some(t) = ty {
        pick.insert("type".into(), t.into());
    }
    let mut notes = Vec::new();
    let fmt = fields::format(
        xml::text(meta, "conversion_mask"),
        xml::text(meta, "decimal_symbol"),
        xml::text(meta, "grouping_symbol"),
        &mut notes,
    );
    for n in notes {
        c.changed("meta", &n, None);
    }
    if let Some(fmt) = fmt {
        pick.insert("format".into(), fmt);
    }
    let precision = xml::trimmed(meta, "precision").and_then(|p| p.parse::<i8>().ok());
    if let Some(p) = precision.filter(|p| *p >= 0 && ty == Some("big_number")) {
        pick.insert("scale".into(), p.into());
    }
}

/// Output name of a pick: its rename, else its name.
fn output_name(pick: &Map<String, Value>) -> &str {
    pick.get("rename")
        .or_else(|| pick.get("name"))
        .and_then(Value::as_str)
        .unwrap_or_default()
}

/// Whether the size setting `name` holds a real size (not empty or -1).
fn sized(n: roxmltree::Node<'_, '_>, name: &str) -> bool {
    xml::trimmed(n, name).is_some_and(|v| v.parse::<i64>().is_ok_and(|v| v >= 0))
}

/// `sort`: keys with their direction (nulls sort lowest, as in the source)
/// and the spill folder. Passing only unique records has no counterpart.
pub fn sort(c: &mut Ctx<'_, '_>) {
    if c.flag("unique_rows") {
        return c.give_up("it also drops duplicate records; add a unique rows node after it.");
    }
    let mut keys = Vec::new();
    let mut case_blind = false;
    let mut collated = false;
    if let Some(list) = xml::child(c.node, "fields") {
        for f in xml::children(list, "field") {
            let Some(name) = xml::trimmed(f, "name") else {
                continue;
            };
            // Missing means yes, like the source.
            let asc = xml::trimmed(f, "ascending").is_none_or(|a| a.eq_ignore_ascii_case("y"));
            case_blind |=
                xml::trimmed(f, "case_sensitive").is_some_and(|s| !s.eq_ignore_ascii_case("y"));
            collated |= xml::flag(f, "collator_enabled");
            let (order, nulls) = if asc {
                ("ascending", "first")
            } else {
                ("descending", "last")
            };
            let mut m = Map::new();
            m.insert("name".into(), name.into());
            if order != "ascending" {
                m.insert("order".into(), order.into());
            }
            if nulls != "last" {
                m.insert("nulls".into(), nulls.into());
            }
            keys.push(Value::Object(m));
        }
    }
    if keys.is_empty() {
        return c.give_up("it names no sort keys.");
    }
    c.set("fields", keys);
    if case_blind {
        c.changed("case_sensitive", "text keys compare case-sensitively", None);
    }
    if collated {
        c.dropped("collator_enabled", "text keys compare by character code.");
    }
    // The source default is the system temporary folder, as here.
    if c.text("directory")
        .is_some_and(|d| !d.contains("java.io.tmpdir"))
    {
        c.copy_text("directory", "temp_folder");
    }
}

/// `split_fields`: the split field, the separator and the new fields.
/// Splitting by ids and quoted parts have no counterpart.
pub fn split_fields(c: &mut Ctx<'_, '_>) {
    let Some(field) = c.trimmed("splitfield") else {
        return c.give_up("it names no field to split.");
    };
    let Some(sep) = c.string("delimiter") else {
        return c.give_up("it has no separator.");
    };
    let mut into = Vec::new();
    let mut notes = Vec::new();
    let mut by_id = false;
    let mut lost = false;
    if let Some(list) = xml::child(c.node, "fields") {
        for f in xml::children(list, "field") {
            by_id |= xml::trimmed(f, "id").is_some();
            lost |= xml::trimmed(f, "nullif").is_some()
                || xml::trimmed(f, "ifnull").is_some()
                || xml::trimmed(f, "trimtype").is_some_and(|t| t != "none");
            let Some(name) = xml::trimmed(f, "name") else {
                continue;
            };
            into.push(typed_part(name, f, &mut notes));
        }
    }
    if by_id {
        return c.give_up("it finds parts by id, and parts are taken by position only.");
    }
    if into.is_empty() {
        return c.give_up("it makes no fields.");
    }
    c.set("field", field);
    c.set("separator", sep);
    c.set("into", into);
    for n in notes {
        c.changed("fields", &n, None);
    }
    if lost {
        c.dropped(
            "fields",
            "per-part null values, defaults and trimming are not applied.",
        );
    }
    if c.trimmed("enclosure").is_some() {
        c.dropped("enclosure", "parts are split without quote handling.");
    }
}

/// One `{ name, type, format }` part of `split_fields`.
fn typed_part(name: &str, f: roxmltree::Node<'_, '_>, notes: &mut Vec<String>) -> Value {
    let mut m = Map::new();
    m.insert("name".into(), name.into());
    let raw = xml::trimmed(f, "type");
    match fields::value_type(raw) {
        Some("string") => {}
        Some(t) => {
            m.insert("type".into(), t.into());
        }
        None => notes.push(format!(
            "field \"{name}\" has type \"{}\", read as text",
            raw.unwrap_or_default()
        )),
    }
    let fmt = fields::format(
        xml::text(f, "format"),
        xml::text(f, "decimal"),
        xml::text(f, "group"),
        notes,
    );
    if let Some(fmt) = fmt {
        m.insert("format".into(), fmt);
    }
    Value::Object(m)
}

/// `unique_rows_sorted`: the key fields, the count field and whether
/// duplicates go to the error link.
pub fn unique_rows_sorted(c: &mut Ctx<'_, '_>) {
    unique_keys(c);
    // Missing means case-insensitive in the source.
    let blind = xml::child(c.node, "fields").is_some_and(|l| {
        xml::children(l, "field").any(|f| {
            !xml::trimmed(f, "case_insensitive").is_some_and(|v| v.eq_ignore_ascii_case("n"))
        })
    });
    if blind {
        c.changed(
            "case_insensitive",
            "text keys compare case-sensitively",
            None,
        );
    }
    if c.flag("count_rows") {
        match c.trimmed("count_field") {
            Some(f) => c.set("count_field", f),
            None => c.dropped("count_rows", "no count field was named."),
        }
    }
}

/// `unique_rows_hash`: the key fields and whether duplicates go to the
/// error link.
pub fn unique_rows_hash(c: &mut Ctx<'_, '_>) {
    unique_keys(c);
}

/// Key fields and the reject flag shared by both unique-rows nodes.
fn unique_keys(c: &mut Ctx<'_, '_>) {
    let names = field_names(c.node, "fields", "field");
    if !names.is_empty() {
        c.set("fields", names);
    }
    if c.flag("reject_duplicate_row") {
        c.set("reject_duplicates", true);
        if c.trimmed("error_description").is_some() {
            c.dropped(
                "error_description",
                "rejected records get the code \"duplicate\".",
            );
        }
    }
}

/// Names under `<list><item><name>`, trimmed, in order, blanks skipped.
fn field_names(n: roxmltree::Node<'_, '_>, list: &str, item: &str) -> Vec<String> {
    let Some(l) = xml::child(n, list) else {
        return Vec::new();
    };
    xml::children(l, item)
        .filter_map(|f| xml::trimmed(f, "name"))
        .map(str::to_owned)
        .collect()
}

#[cfg(test)]
#[path = "shape_tests.rs"]
mod tests;
