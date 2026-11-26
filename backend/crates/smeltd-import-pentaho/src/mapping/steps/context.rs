//! Converters of the nodes that read or write what surrounds a run rather
//! than records: `get_system_info`, `get_variables`, `set_variables`,
//! `to_result`, `from_result`, and the fixed records of `data_grid`.

use serde_json::{Map, Value};

use crate::convert::Ctx;
use crate::{fields, vars, xml};

/// `get_system_info`: one `{ name, info }` per source field. A fact with no
/// counterpart makes the whole step a placeholder, since leaving a field
/// out would change the record.
pub fn get_system_info(c: &mut Ctx<'_, '_>) {
    let mut out = Vec::new();
    if let Some(list) = xml::child(c.node, "fields") {
        for f in xml::children(list, "field") {
            let Some(name) = xml::trimmed(f, "name") else {
                continue;
            };
            let raw = xml::trimmed(f, "type").unwrap_or_default();
            let Some((info, note)) = system_info(raw) else {
                return c.give_up(&format!(
                    "field \"{name}\" reads \"{raw}\", which has no counterpart."
                ));
            };
            if let Some(note) = note {
                c.changed("fields", &format!("field \"{name}\": {note}"), Some(raw));
            }
            let mut m = Map::new();
            m.insert("name".into(), name.into());
            m.insert("info".into(), info.into());
            out.push(Value::Object(m));
        }
    }
    if out.is_empty() {
        return c.give_up("it reads no facts.");
    }
    c.set("fields", out);
}

/// Smeltd `info` for a source fact, by code or description, with a note when
/// the value differs a little. `None` when there is no counterpart.
fn system_info(raw: &str) -> Option<(&'static str, Option<&'static str>)> {
    let key = raw.to_ascii_lowercase().replace(' ', "");
    Some(match key.as_str() {
        "systemdatefixed" | "systemdate(fixed)" => ("now", None),
        "systemdatevariable" | "systemdate(variable)" => (
            "now",
            Some("the time is read once when the node starts, not per record"),
        ),
        "todaystart" => ("today", Some("it is a date, not a time at midnight")),
        "yesterdaystart" => ("yesterday", Some("it is a date, not a time at midnight")),
        "hostname" | "hostnamenetworksetup" | "hostnamereal" => ("host_name", None),
        "currentpid" => ("process_id", None),
        "availableprocessors" => ("cpu_count", None),
        "kettleversion" => ("engine_version", Some("it holds the smeltd version")),
        _ => return None,
    })
}

/// `get_variables`: one `{ name, variable, type, format }` per field. The
/// source may build a value from text around references; only a single
/// reference has a counterpart.
pub fn get_variables(c: &mut Ctx<'_, '_>) {
    let mut out = Vec::new();
    let mut notes = Vec::new();
    if let Some(list) = xml::child(c.node, "fields") {
        for f in xml::children(list, "field") {
            let Some(name) = xml::trimmed(f, "name") else {
                continue;
            };
            let raw = xml::trimmed(f, "variable").unwrap_or_default();
            let Some(variable) = single_reference(raw) else {
                return c.give_up(&format!(
                    "field \"{name}\" reads \"{raw}\", which is not one variable."
                ));
            };
            let mut m = Map::new();
            m.insert("name".into(), name.into());
            m.insert("variable".into(), variable.into());
            let raw_type = xml::trimmed(f, "type");
            let ty = fields::value_type(raw_type).unwrap_or_else(|| {
                notes.push(format!(
                    "field \"{name}\" has type \"{}\", read as text",
                    raw_type.unwrap_or_default()
                ));
                "string"
            });
            if ty != "string" {
                m.insert("type".into(), ty.into());
            }
            let fmt = fields::format(
                xml::text(f, "format"),
                xml::text(f, "decimal"),
                xml::text(f, "group"),
                &mut notes,
            );
            if let Some(fmt) = fmt {
                m.insert("format".into(), fmt);
            }
            if xml::trimmed(f, "trim_type").is_some_and(|t| t != "none") {
                notes.push(format!("field \"{name}\" is not trimmed"));
            }
            out.push(Value::Object(m));
        }
    }
    for n in notes {
        c.changed("fields", &n, None);
    }
    if out.is_empty() {
        return c.give_up("it reads no variables.");
    }
    c.set("fields", out);
}

/// The variable name of text that is exactly one reference (`${X}` or
/// `%%X%%`), cleaned like every other name. `None` for anything else,
/// including the folder of the file.
fn single_reference(raw: &str) -> Option<String> {
    let out = vars::rewrite(raw);
    let name = out.strip_prefix("${")?.strip_suffix('}')?;
    (!name.is_empty() && !name.contains(['$', '{', '}'])).then(|| name.to_owned())
}

/// `set_variables`: one `{ field, variable }` per source field. Smeltd
/// keeps a set value for the rest of the run, which is the root scope;
/// narrower scopes are reported.
pub fn set_variables(c: &mut Ctx<'_, '_>) {
    let mut out = Vec::new();
    if let Some(list) = xml::child(c.node, "fields") {
        for f in xml::children(list, "field") {
            let Some(field) = xml::trimmed(f, "field_name") else {
                continue;
            };
            let raw = xml::trimmed(f, "variable_name").unwrap_or_default();
            let variable = vars::clean_name(raw);
            if let Err(why) = settable(&variable) {
                return c.give_up(&format!("variable \"{raw}\" {why}"));
            }
            if variable != raw {
                c.changed(
                    "variable_name",
                    &format!("\"{raw}\" is set as \"{variable}\""),
                    None,
                );
            }
            match xml::trimmed(f, "variable_type") {
                None | Some("JVM" | "ROOT_JOB") => {}
                Some(scope) => c.changed(
                    "variable_type",
                    &format!("\"{variable}\" is kept for the rest of the run"),
                    Some(scope),
                ),
            }
            if xml::text(f, "default_value").is_some_and(|d| !d.is_empty()) {
                c.dropped(
                    "default_value",
                    &format!("\"{variable}\" is only set when a record arrives."),
                );
            }
            let mut m = Map::new();
            m.insert("field".into(), field.into());
            m.insert("variable".into(), variable.into());
            out.push(Value::Object(m));
        }
    }
    if out.is_empty() {
        return c.give_up("it sets no variables.");
    }
    c.set("variables", out);
}

/// Why Smeltd can't set the variable `name`: built-ins and `SMELTD_*` names
/// are kept for smeltd itself. Mirrors the engine's own check.
pub(super) fn settable(name: &str) -> Result<(), &'static str> {
    if smeltd_spec::vars::BUILTINS.contains(&name) {
        return Err("is set by smeltd itself.");
    }
    if name.starts_with("SMELTD_") {
        return Err("starts with SMELTD_, which is kept for smeltd's own settings.");
    }
    Ok(())
}

/// `to_result`: no settings.
pub fn to_result(_: &mut Ctx<'_, '_>) {}

/// `from_result`: the expected fields with their types.
pub fn from_result(c: &mut Ctx<'_, '_>) {
    let mut out = Vec::new();
    if let Some(list) = xml::child(c.node, "fields") {
        for f in xml::children(list, "field") {
            let Some(name) = xml::trimmed(f, "name") else {
                continue;
            };
            let mut m = Map::new();
            m.insert("name".into(), name.into());
            if let Some(ty) = fields::value_type(xml::trimmed(f, "type")) {
                m.insert("type".into(), ty.into());
            }
            out.push(Value::Object(m));
        }
    }
    if !out.is_empty() {
        c.set("fields", out);
    }
}

/// `data_grid`: the typed fields and every row as text, converted by the
/// engine like any text it reads. Empty items and items equal to the
/// field's null value are null; "set empty string" fields hold `""`.
pub fn data_grid(c: &mut Ctx<'_, '_>) {
    /// What one column of every row holds besides its own items.
    struct Column {
        /// Value of every row: `""`, when set so.
        empty: bool,
        /// Items equal to this are null.
        null_if: Option<String>,
    }
    let mut out = Vec::new();
    let mut columns = Vec::new();
    let mut notes = Vec::new();
    if let Some(list) = xml::child(c.node, "fields") {
        for f in xml::children(list, "field") {
            let Some(name) = xml::trimmed(f, "name") else {
                return c.give_up("a field has no name.");
            };
            let mut m = Map::new();
            m.insert("name".into(), name.into());
            let raw_type = xml::trimmed(f, "type");
            let ty = fields::value_type(raw_type).unwrap_or_else(|| {
                notes.push(format!(
                    "field \"{name}\" has type \"{}\", read as text",
                    raw_type.unwrap_or_default()
                ));
                "string"
            });
            if ty != "string" {
                m.insert("type".into(), ty.into());
            }
            let fmt = fields::format(
                xml::text(f, "format"),
                xml::text(f, "decimal"),
                xml::text(f, "group"),
                &mut notes,
            );
            if let Some(fmt) = fmt {
                m.insert("format".into(), fmt);
            }
            let mut empty = xml::flag(f, "set_empty_string");
            if empty && ty != "string" {
                notes.push(format!("field \"{name}\" is null, not an empty {ty}"));
                empty = false;
            }
            columns.push(Column {
                empty,
                null_if: xml::text(f, "field_null_if").map(str::to_owned),
            });
            out.push(Value::Object(m));
        }
    }
    if out.is_empty() {
        return c.give_up("it has no fields.");
    }
    let mut rows = Vec::new();
    let mut ragged = false;
    if let Some(data) = xml::child(c.node, "data") {
        for line in xml::children(data, "line") {
            let items: Vec<Option<&str>> = xml::children(line, "item")
                .map(|i| i.text().filter(|t| !t.is_empty()))
                .collect();
            ragged |= items.len() > columns.len();
            let row: Vec<Value> = columns
                .iter()
                .enumerate()
                .map(|(i, col)| match items.get(i).copied().flatten() {
                    _ if col.empty => Value::from(""),
                    Some(t) if col.null_if.as_deref() == Some(t) => Value::Null,
                    // The source reads items as written; `$${` keeps `${` text.
                    Some(t) => Value::from(t.replace("${", "$${")),
                    None => Value::Null,
                })
                .collect();
            rows.push(Value::Array(row));
        }
    }
    for n in notes {
        c.changed("fields", &n, None);
    }
    if ragged {
        c.dropped("data", "items past the last field.");
    }
    c.set("fields", out);
    if !rows.is_empty() {
        c.set("rows", rows);
    }
}

#[cfg(test)]
#[path = "context_tests.rs"]
mod tests;
