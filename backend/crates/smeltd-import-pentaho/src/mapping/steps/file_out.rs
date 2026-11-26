//! Converters of the file writing nodes: `text_file_output`,
//! `json_output` and `excel_output`.

use roxmltree::Node;
use serde_json::{Map, Value};

use super::files::{drop_flags, drop_texts, one_char, output_file};
use crate::convert::Ctx;
use crate::{fields, xml};

/// File name settings (inside `<file>`) that put more than the name in it.
const NAME_PARTS: [&str; 4] = ["split", "haspartno", "add_date", "add_time"];

/// The `<file>` element of the step, or a give-up when there is none.
fn file_node<'a, 'i>(c: &mut Ctx<'a, 'i>) -> Option<Node<'a, 'i>> {
    let f = xml::child(c.node, "file");
    if f.is_none() {
        c.give_up("it writes no file.");
    }
    f
}

/// The output file name of `<file>`, with the name parts and splitting
/// reported. Gives up (and returns `None`) when there is no name.
fn file_name(c: &mut Ctx<'_, '_>, f: Node<'_, '_>) -> Option<String> {
    let Some(name) = xml::trimmed(f, "name") else {
        c.give_up("it names no file.");
        return None;
    };
    for t in NAME_PARTS {
        if xml::flag(f, t) {
            c.dropped(t, "the file name is used as written.");
        }
    }
    if xml::flag(f, "SpecifyFormat") {
        c.dropped("SpecifyFormat", "the file name is used as written.");
    }
    if xml::trimmed(f, "splitevery").is_some_and(|n| n != "0") {
        c.dropped("splitevery", "all records go to one file.");
    }
    Some(output_file(name, xml::text(f, "extention")))
}

/// `{ name, format }` output fields of `<fields>`; `key_tag` names the
/// element giving the key the field is written under (none for text).
/// The source's per-field null texts are returned too.
fn out_fields(
    c: &mut Ctx<'_, '_>,
    key_tag: Option<&str>,
    keep_format: bool,
) -> (Vec<Value>, Vec<String>) {
    let mut out = Vec::new();
    let mut nulls = Vec::new();
    let mut notes = Vec::new();
    if let Some(list) = xml::child(c.node, "fields") {
        for f in xml::children(list, "field") {
            let Some(name) = xml::trimmed(f, "name") else {
                continue;
            };
            let mut m = Map::new();
            m.insert("name".into(), name.into());
            if let Some(k) = key_tag
                .and_then(|t| xml::trimmed(f, t))
                .filter(|k| *k != name)
            {
                m.insert("key".into(), k.into());
            }
            if keep_format {
                let fmt = fields::format(
                    xml::text(f, "format"),
                    xml::text(f, "decimal"),
                    xml::text(f, "group"),
                    &mut notes,
                );
                if let Some(fmt) = fmt {
                    m.insert("format".into(), fmt);
                }
            } else if xml::trimmed(f, "format").is_some() {
                notes.push(format!(
                    "field \"{name}\" is written without its cell format"
                ));
            }
            if let Some(n) = xml::text(f, "nullif").filter(|n| !n.is_empty()) {
                nulls.push(n.to_owned());
            }
            out.push(Value::Object(m));
        }
    }
    for n in notes {
        c.changed("fields", &n, None);
    }
    (out, nulls)
}

/// `text_file_output`: the file, delimiter, quoting, header, line ending,
/// character set, compression and fields.
pub fn text_file_output(c: &mut Ctx<'_, '_>) {
    if c.flag("fileNameInField") {
        return c.give_up("it takes the file name from a field.");
    }
    let Some(f) = file_node(c) else { return };
    if xml::flag(f, "is_command") || xml::flag(f, "servlet_output") {
        return c.give_up("it writes to a command or a web response, not a file.");
    }
    let Some(name) = file_name(c, f) else { return };
    c.set("file", name);
    c.set("header", c.flag("header"));
    one_char(c, "separator", "delimiter");
    one_char(c, "enclosure", "quote");
    if c.flag("enclosure_forced") {
        c.set("quote_all", true);
    }
    match c.trimmed("format") {
        Some("DOS") => c.set("line_end", "crlf"),
        Some("None") => c.changed("format", "lines end with a line feed", Some("None")),
        _ => {}
    }
    if let Some(e) = c.trimmed("encoding") {
        c.set("encoding", e);
    }
    match c.trimmed("compression") {
        None | Some("None") => {}
        Some("GZip") => c.set("compression", "gzip"),
        Some(other) => return c.give_up(&format!("it writes {other} compressed files.")),
    }
    if xml::flag(f, "append") {
        c.set("append", true);
    }
    let node = c.node;
    drop_flags(c, node, &["footer"], "it has no counterpart.");
    drop_flags(
        c,
        f,
        &["pad", "fast_dump"],
        "values are written as they are.",
    );
    drop_texts(c, node, &["endedLine"], "it has no counterpart.");
    let (out, nulls) = out_fields(c, None, true);
    if let Some(first) = nulls.first() {
        c.set("null", first.as_str());
        if nulls.iter().any(|n| n != first) {
            c.changed(
                "nullif",
                &format!("every missing value is written as \"{first}\""),
                None,
            );
        }
    }
    if !out.is_empty() {
        c.set("fields", out);
    }
}

/// `json_output`: the file and/or output field, the block around the
/// records and the fields.
pub fn json_output(c: &mut Ctx<'_, '_>) {
    let op = c.trimmed("operation_type").unwrap_or("writetofile");
    let to_field = matches!(op, "outputvalue" | "both");
    let to_file = matches!(op, "writetofile" | "both");
    if to_field {
        let Some(f) = c.trimmed("outputValue") else {
            return c.give_up("it writes to a field but names none.");
        };
        c.set("output_field", f);
        c.changed(
            "outputValue",
            "the field holds each record's own object, not a block of records",
            None,
        );
    }
    if to_file {
        let Some(f) = file_node(c) else { return };
        if xml::flag(f, "servlet_output") {
            return c.give_up("it writes to a web response, not a file.");
        }
        let Some(name) = file_name(c, f) else { return };
        c.set("file", name);
        if xml::flag(f, "append") {
            return c.give_up("it adds a block to an existing file.");
        }
        if let Some(b) = c.trimmed("jsonBloc") {
            c.set("block", b);
        }
        if c.trimmed("nrRowsInBloc")
            .is_some_and(|n| !matches!(n, "0" | ""))
        {
            c.changed(
                "nrRowsInBloc",
                "all records go in one block",
                c.trimmed("nrRowsInBloc"),
            );
        }
    }
    if let Some(e) = c.trimmed("encoding") {
        c.set("encoding", e);
    }
    let node = c.node;
    drop_flags(c, node, &["compatibility_mode"], "it has no counterpart.");
    let (out, _) = out_fields(c, Some("element"), false);
    if !out.is_empty() {
        c.set("fields", out);
    }
}

/// `excel_output`: the workbook, sheet, header, appending and fields.
pub fn excel_output(c: &mut Ctx<'_, '_>) {
    let Some(f) = file_node(c) else { return };
    let Some(mut name) = file_name(c, f) else {
        return;
    };
    if let Some(stem) = name.strip_suffix(".xls") {
        c.changed("extention", "workbooks are written as xlsx", Some("xls"));
        name = format!("{stem}.xlsx");
    }
    c.set("file", name);
    if let Some(s) = xml::trimmed(f, "sheetname") {
        c.set("sheet", s);
    }
    c.set("header", c.flag("header"));
    if c.trimmed("startingCell")
        .is_some_and(|s| !s.eq_ignore_ascii_case("A1"))
    {
        return c.give_up("it starts writing after cell A1.");
    }
    if c.flag("appendLines") {
        c.set("append", true);
    }
    let node = c.node;
    drop_flags(
        c,
        node,
        &["footer", "makeSheetActive"],
        "it has no counterpart.",
    );
    drop_flags(
        c,
        f,
        &["autosizecolums", "protect_sheet", "stream_data"],
        "it has no counterpart.",
    );
    if xml::child(node, "template").is_some_and(|t| xml::flag(t, "enabled")) {
        c.dropped("template", "the workbook is written from scratch.");
    }
    let (out, _) = out_fields(c, Some("title"), false);
    if !out.is_empty() {
        c.set("fields", out);
    }
}

#[cfg(test)]
#[path = "file_out_tests.rs"]
mod tests;
