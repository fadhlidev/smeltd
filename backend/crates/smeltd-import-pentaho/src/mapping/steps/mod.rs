//! Converters for pipeline nodes, one function per source step type. Each
//! reads the step element through [`Ctx`] and fills the node config with
//! the keys documented by `smeltd describe nodes <id>`.

use serde_json::{Map, Value};

use crate::convert::Ctx;
use crate::{fields, xml};

mod checks;
mod compute;
mod condition;
mod context;
mod database;
mod file_in;
mod file_out;
mod files;
mod flow;
mod formula;
mod join;
mod keys;
mod mail;
mod route;
mod shape;
mod text;

pub use checks::{
    check_connections, evaluate_records_number, file_exists, files_exist, simple_evaluation,
    sql_task, table_exists,
};
pub use compute::{calculator, group_by, memory_group_by};
pub use context::{
    data_grid, from_result, get_system_info, get_variables, set_variables, to_result,
};
pub use database::{
    database_lookup, delete, execute_sql_script, table_input, table_output, update, upsert,
};
pub use file_in::{csv_file_input, excel_input, json_input, text_file_input};
pub use file_out::{excel_output, json_output, text_file_output};
pub use flow::{abort, delay, run_pipeline, run_workflow, set_values, shell, special, success};
pub use formula::formula;
pub use join::{merge_join, stream_lookup};
pub use keys::{sort, unique_rows_hash, unique_rows_sorted};
pub use mail::mail;
pub use route::{abort_pipeline, append_streams, filter_records, switch};
pub use shape::{add_constants, add_sequence, concat_fields, select_values, split_fields};
pub use text::{if_null, null_if, replace_in_string, string_operations, value_mapper};

/// `dummy`: no settings.
pub fn dummy(_: &mut Ctx<'_, '_>) {}

/// `generate_records`: the record count and the constant fields.
pub fn generate_records(c: &mut Ctx<'_, '_>) {
    match c.whole("limit") {
        Some(n) => c.set("limit", n),
        None => {
            c.set("limit", 10);
            c.changed("limit", "no record count was set, so 10 is used", None);
        }
    }
    if c.flag("never_ending") {
        c.dropped(
            "never_ending",
            "records are always generated up to the count.",
        );
    }
    let mut out = Vec::new();
    let mut notes = Vec::new();
    if let Some(list) = xml::child(c.node, "fields") {
        for f in xml::children(list, "field") {
            if let Some(field) = constant_field(f, &mut notes) {
                out.push(field);
            }
        }
    }
    for n in notes {
        c.changed("fields", &n, None);
    }
    if !out.is_empty() {
        c.set("fields", out);
    }
}

/// One `{ name, type, value, format }` field of `generate_records`, or
/// `None` without a name. Problems are added to `notes`.
pub(super) fn constant_field(f: roxmltree::Node<'_, '_>, notes: &mut Vec<String>) -> Option<Value> {
    let name = xml::trimmed(f, "name")?;
    let mut m = Map::new();
    m.insert("name".into(), name.into());
    let raw_type = xml::trimmed(f, "type");
    let mut ty = match fields::value_type(raw_type) {
        Some(t) => t,
        None => {
            notes.push(format!(
                "field \"{name}\" has type \"{}\", read as text",
                raw_type.unwrap_or_default()
            ));
            "string"
        }
    };
    let decimal = xml::text(f, "decimal");
    let group = xml::text(f, "group");
    let value = match xml::text(f, "nullif") {
        Some(v) => Some(crate::vars::rewrite(v)),
        None if xml::flag(f, "set_empty_string") => Some(String::new()),
        None => None,
    };
    // Empty text is no value for every type but text.
    let value = value.filter(|v| ty == "string" || !v.trim().is_empty());
    let value = value.map(|v| match fields::typed_value(ty, &v, decimal, group) {
        Some(typed) => typed,
        None => {
            notes.push(format!(
                "field \"{name}\" holds \"{v}\", which is not a plain {ty}, so it is read as text"
            ));
            ty = "string";
            v.into()
        }
    });
    if ty != "string" {
        m.insert("type".into(), ty.into());
    }
    if let Some(v) = value {
        m.insert("value".into(), v);
    }
    // Number masks only matter for text values; typed ones are parsed above.
    if !matches!(ty, "integer" | "number" | "boolean") {
        let fmt = fields::format(xml::text(f, "format"), decimal, group, notes);
        if let Some(fmt) = fmt {
            m.insert("format".into(), fmt);
        }
    }
    Some(Value::Object(m))
}

/// `write_to_log`: the log level. Header, message, row limit and the field
/// subset have no counterpart: every field is written.
pub fn write_to_log(c: &mut Ctx<'_, '_>) {
    let raw = c.trimmed("loglevel");
    let level = match raw {
        None | Some("log_level_basic" | "log_level_minimal") => "info",
        Some("log_level_error") => "error",
        Some("log_level_detailed" | "log_level_debug" | "log_level_rowlevel") => "debug",
        Some(other) => {
            c.changed(
                "loglevel",
                "this level has no counterpart, so \"error\" is used",
                Some(other),
            );
            "error"
        }
    };
    c.set("level", level);
    if c.trimmed("logmessage").is_some() {
        c.dropped("logmessage", "the log lines carry no extra message.");
    }
    if c.flag("limitRows") {
        c.dropped("limitRows", "every record is written.");
    }
    let picked =
        xml::child(c.node, "fields").is_some_and(|f| xml::children(f, "field").next().is_some());
    if picked {
        c.dropped("fields", "every field of the record is written.");
    }
}

#[cfg(test)]
mod tests;
