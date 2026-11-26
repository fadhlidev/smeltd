//! Converters of the file reading nodes: `csv_file_input`,
//! `text_file_input`, `json_input` and `excel_input`.

use serde_json::Value;

use super::files::{drop_flags, drop_texts, input_field, input_fields, input_file, one_char};
use crate::convert::Ctx;
use crate::{vars, xml};

/// Settings for extra fields (row numbers, file facts) that have no
/// counterpart on any file reading node.
const EXTRA_FIELDS: [&str; 10] = [
    "rownum_field",
    "sheetrownumfield",
    "shortFileFieldName",
    "pathFieldName",
    "hiddenFieldName",
    "lastModificationTimeFieldName",
    "uriNameFieldName",
    "rootUriNameFieldName",
    "extensionFieldName",
    "sizeFieldName",
];

/// Error handling settings; Smeltd sends bad records down the error link.
const ERROR_FLAGS: [&str; 3] = ["error_ignored", "error_line_skipped", "skip_bad_files"];

/// Settings every file reader leaves out the same way.
fn common(c: &mut Ctx<'_, '_>) {
    let node = c.node;
    drop_texts(c, node, &EXTRA_FIELDS, "Smeltd adds no such field.");
    drop_flags(
        c,
        node,
        &ERROR_FLAGS,
        "records that don't fit go down the error link.",
    );
    if c.trimmed("limit").is_some_and(|l| l != "0") {
        c.dropped("limit", "every record is read; add a filter to keep fewer.");
    }
    if c.flag("accept_filenames") {
        c.give_up("it reads the file names sent by another step.");
    }
}

/// `csv_file_input`: the file, delimiter, quote, header and fields.
pub fn csv_file_input(c: &mut Ctx<'_, '_>) {
    common(c);
    if c.abandoned.is_some() {
        return;
    }
    let Some(file) = c.trimmed("filename").map(vars::rewrite) else {
        return c.give_up("it reads no file.");
    };
    c.set("file", file);
    c.set("header", c.flag("header"));
    one_char(c, "separator", "delimiter");
    one_char(c, "enclosure", "quote");
    if let Some(e) = c
        .trimmed("encoding")
        .filter(|e| !e.eq_ignore_ascii_case("UTF-8"))
    {
        return c.give_up(&format!(
            "it reads the character set {e}; use text_file_input for other character sets."
        ));
    }
    let node = c.node;
    drop_flags(
        c,
        node,
        &["include_filename"],
        "use text_file_input for the file name field.",
    );
    drop_flags(
        c,
        node,
        &["lazy_conversion", "parallel"],
        "Smeltd decides how it reads.",
    );
    if let Some(f) = input_fields(c, false) {
        c.set("fields", f);
    }
}

/// `text_file_input`: one file or pattern, delimited or fixed width.
pub fn text_file_input(c: &mut Ctx<'_, '_>) {
    common(c);
    if c.abandoned.is_some() {
        return;
    }
    let Some(file) = input_file(c) else { return };
    c.set("file", file);
    let fixed = xml::path_text(c.node, &["file", "type"])
        .is_some_and(|t| t.trim().eq_ignore_ascii_case("Fixed"));
    if fixed {
        c.set("format", "fixed");
    } else {
        one_char(c, "separator", "delimiter");
        one_char(c, "enclosure", "quote");
    }
    let header = c.flag("header");
    c.set("header", header);
    if header && c.trimmed("nr_headerlines").is_some_and(|n| n != "1") {
        c.changed(
            "nr_headerlines",
            "only the first line is skipped",
            c.trimmed("nr_headerlines"),
        );
    }
    if let Some(e) = c.trimmed("encoding") {
        c.set("encoding", e);
    }
    match xml::path_text(c.node, &["file", "compression"]).map(str::trim) {
        None | Some("" | "None") => {}
        Some("GZip") => c.set("compression", "gzip"),
        Some(other) => return c.give_up(&format!("it reads {other} compressed files.")),
    }
    if c.flag("include")
        && let Some(f) = c.trimmed("include_field")
    {
        c.set("file_name_field", f);
    }
    let node = c.node;
    drop_flags(
        c,
        node,
        &[
            "footer",
            "line_wrapped",
            "layout_paged",
            "noempty",
            "passing_through_fields",
        ],
        "it has no counterpart.",
    );
    if xml::child(node, "filters").is_some_and(|f| f.children().any(|n| n.is_element())) {
        c.dropped("filters", "add a filter node after this one.");
    }
    if let Some(f) = input_fields(c, fixed) {
        c.set("fields", f);
    }
}

/// `json_input`: documents from a file or a field, one JSONPath per field.
pub fn json_input(c: &mut Ctx<'_, '_>) {
    common(c);
    if c.abandoned.is_some() {
        return;
    }
    if c.flag("readurl") {
        return c.give_up("it reads documents from the web.");
    }
    if c.flag("IsInFields") {
        let Some(f) = c.trimmed("valueField") else {
            return c.give_up("it reads a field but names none.");
        };
        c.set("source_field", f);
        if c.flag("removeSourceField") {
            c.dropped("removeSourceField", "the incoming fields are kept.");
        }
    } else {
        let Some(file) = input_file(c) else { return };
        c.set("file", file);
        if c.flag("include")
            && let Some(f) = c.trimmed("include_field")
        {
            c.set("file_name_field", f);
        }
    }
    let node = c.node;
    drop_flags(
        c,
        node,
        &[
            "ignoreMissingPath",
            "IsIgnoreEmptyFile",
            "doNotFailIfNoFile",
        ],
        "it has no counterpart.",
    );
    let mut out = Vec::new();
    let mut notes = Vec::new();
    if let Some(list) = xml::child(node, "fields") {
        for f in xml::children(list, "field") {
            let Some(path) = xml::trimmed(f, "path") else {
                continue;
            };
            if let Ok(Some(Value::Object(mut m))) = input_field(f, false, &mut notes) {
                m.insert("path".into(), path.into());
                out.push(Value::Object(m));
            }
        }
    }
    for n in notes {
        c.changed("fields", &n, None);
    }
    if out.is_empty() {
        return c.give_up("it declares no fields with a path.");
    }
    c.set("fields", out);
}

/// `excel_input`: the workbook, its sheets, the rows to skip and fields.
pub fn excel_input(c: &mut Ctx<'_, '_>) {
    common(c);
    if c.abandoned.is_some() {
        return;
    }
    let Some(file) = input_file(c) else { return };
    c.set("file", file);
    let mut sheets = Vec::new();
    let mut rows = Vec::new();
    if let Some(list) = xml::child(c.node, "sheets") {
        for s in xml::children(list, "sheet") {
            let Some(name) = xml::trimmed(s, "name") else {
                continue;
            };
            if xml::trimmed(s, "startcol").is_some_and(|n| n != "0") {
                return c.give_up(&format!("sheet \"{name}\" starts after column A."));
            }
            sheets.push(Value::from(name));
            rows.push(
                xml::trimmed(s, "startrow")
                    .and_then(|n| n.parse::<u32>().ok())
                    .unwrap_or(0),
            );
        }
    }
    if !sheets.is_empty() {
        c.set("sheets", sheets);
    }
    if let Some(&first) = rows.first() {
        if rows.iter().any(|r| *r != first) {
            return c.give_up("its sheets start at different rows.");
        }
        if first > 0 {
            c.set("skip_rows", first);
        }
    }
    c.set("header", c.flag("header"));
    if let Some(f) = c.trimmed("filefield") {
        c.set("file_name_field", f);
    }
    let node = c.node;
    drop_flags(
        c,
        node,
        &["stoponempty", "strict_types"],
        "it has no counterpart.",
    );
    drop_texts(
        c,
        node,
        &["sheetfield", "rownumfield", "password"],
        "it has no counterpart.",
    );
    let Some(mut fields) = input_fields(c, false) else {
        return;
    };
    for f in &mut fields {
        let number = matches!(
            f.get("type").and_then(Value::as_str),
            Some("integer" | "number" | "big_number")
        );
        if number
            && let Some(m) = f.as_object_mut()
            && m.remove("format").is_some()
        {
            let name = m
                .get("name")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_owned();
            c.changed(
                "fields",
                &format!("field \"{name}\" drops its format: number cells hold numbers"),
                None,
            );
        }
    }
    c.set("fields", fields);
}

#[cfg(test)]
#[path = "file_in_tests.rs"]
mod tests;
