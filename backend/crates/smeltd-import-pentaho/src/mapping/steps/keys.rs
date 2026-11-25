//! Converters of the nodes that compare records by key fields: `sort` and
//! the two unique-rows nodes.

use serde_json::{Map, Value};

use super::shape::field_names;
use crate::convert::Ctx;
use crate::xml;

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

#[cfg(test)]
#[path = "keys_tests.rs"]
mod tests;
