//! Helpers shared by the file node converters: file names (with the
//! source's regular-expression masks turned into name patterns), typed
//! input fields and output fields.

use roxmltree::Node;
use serde_json::{Map, Value};

use crate::convert::Ctx;
use crate::{fields, vars, xml};

/// The one file an input step reads, from its `<file>` list: a name, or a
/// folder plus a mask that becomes a `folder/*.txt` pattern. Gives up (and
/// returns `None`) on no file, several files, or a mask with no pattern
/// counterpart. Settings left out are reported.
pub fn input_file(c: &mut Ctx<'_, '_>) -> Option<String> {
    let Some(list) = xml::child(c.node, "file") else {
        c.give_up("it reads no file.");
        return None;
    };
    let (names, masks, excludes) = (
        texts(list, "name"),
        texts(list, "filemask"),
        texts(list, "exclude_filemask"),
    );
    let set: Vec<usize> = (0..names.len()).filter(|&i| !names[i].is_empty()).collect();
    let i = match set.as_slice() {
        [i] => *i,
        [] => {
            c.give_up("it reads no file.");
            return None;
        }
        _ => {
            c.give_up("it reads several files; one file or one pattern is supported.");
            return None;
        }
    };
    if excludes.iter().any(|e| !e.is_empty()) {
        c.dropped(
            "exclude_filemask",
            "every file matching the pattern is read.",
        );
    }
    if xml::children(list, "include_subfolders").any(|n| n.text().is_some_and(|t| t.trim() == "Y"))
    {
        c.dropped("include_subfolders", "only the folder itself is searched.");
    }
    let name = vars::rewrite(names[i]);
    match masks.get(i).filter(|m| !m.is_empty()) {
        None => Some(name),
        Some(mask) => match glob(mask) {
            Some(g) => Some(format!("{}/{g}", name.trim_end_matches(['/', '\\']))),
            None => {
                c.give_up(&format!(
                    "its file mask \"{mask}\" has no file name pattern counterpart."
                ));
                None
            }
        },
    }
}

/// Trimmed text of every child element `tag` of `list`, empty ones too, so
/// the lists of a `<file>` element line up by position.
fn texts<'a>(list: Node<'a, '_>, tag: &'static str) -> Vec<&'a str> {
    xml::children(list, tag)
        .map(|n| n.text().unwrap_or_default().trim())
        .collect()
}

/// The file name pattern (`*`, `?`) matching what the regular expression
/// `re` matches as a whole, or `None` when it uses more than `.`, `.*`,
/// `.+`, escapes and plain characters.
pub fn glob(re: &str) -> Option<String> {
    let re = re.strip_prefix('^').unwrap_or(re);
    let re = re.strip_suffix('$').unwrap_or(re);
    let chars: Vec<char> = re.chars().collect();
    let mut out = String::new();
    let mut i = 0;
    while i < chars.len() {
        let c = chars[i];
        let next = chars.get(i + 1).copied();
        match c {
            '.' if next == Some('*') => {
                out.push('*');
                i += 2;
            }
            '.' if next == Some('+') => {
                out.push_str("?*");
                i += 2;
            }
            '.' => {
                out.push('?');
                i += 1;
            }
            '\\' => match next {
                Some(e) if e.is_ascii_punctuation() && !"*?[]{}".contains(e) => {
                    out.push(e);
                    i += 2;
                }
                _ => return None,
            },
            c if c.is_alphanumeric() || " -_~,;=@#%&!'".contains(c) => {
                out.push(c);
                i += 1;
            }
            _ => return None,
        }
    }
    (!out.is_empty()).then_some(out)
}

/// The output file of `name` plus the source's separate extension
/// (`out/data` and `csv` make `out/data.csv`), references rewritten.
pub fn output_file(name: &str, extension: Option<&str>) -> String {
    let name = vars::rewrite(name.trim());
    match extension.map(str::trim).filter(|e| !e.is_empty()) {
        Some(e) => format!("{name}.{}", vars::rewrite(e.trim_start_matches('.'))),
        None => name,
    }
}

/// One `{ name, type, scale, format, width }` input field from a source
/// `<field>`; `width` (from `length`) only when `fixed`. `None` without a
/// name. Problems go to `notes`.
///
/// # Errors
/// Why the step can't be converted: a fixed-width field without a width.
pub fn input_field(
    f: Node<'_, '_>,
    fixed: bool,
    notes: &mut Vec<String>,
) -> Result<Option<Value>, String> {
    let Some(name) = xml::trimmed(f, "name") else {
        return Ok(None);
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
    let precision = xml::trimmed(f, "precision").and_then(|p| p.parse::<i8>().ok());
    if let (Some(p), "big_number") = (precision.filter(|p| (0..=38).contains(p)), ty) {
        m.insert("scale".into(), p.into());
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
    if fixed {
        match xml::trimmed(f, "length")
            .and_then(|l| l.parse::<usize>().ok())
            .filter(|l| *l > 0)
        {
            Some(w) => {
                m.insert("width".into(), w.into());
            }
            None => return Err(format!("fixed-width field \"{name}\" has no length.")),
        }
    } else if xml::trimmed(f, "trim_type").is_some_and(|t| t != "none") {
        notes.push(format!("field \"{name}\" is not trimmed"));
    }
    for (tag, what) in [("nullif", "null-if text"), ("ifnull", "default value")] {
        if xml::trimmed(f, tag).is_some() {
            notes.push(format!("field \"{name}\": its {what} was left out"));
        }
    }
    if xml::flag(f, "repeat") {
        notes.push(format!(
            "field \"{name}\" doesn't repeat the previous value when empty"
        ));
    }
    Ok(Some(Value::Object(m)))
}

/// The input fields of the step's `<fields>` list, see [`input_field`].
/// Gives up (and returns `None`) on a bad field or no field at all.
pub fn input_fields(c: &mut Ctx<'_, '_>, fixed: bool) -> Option<Vec<Value>> {
    let mut out = Vec::new();
    let mut notes = Vec::new();
    if let Some(list) = xml::child(c.node, "fields") {
        for f in xml::children(list, "field") {
            match input_field(f, fixed, &mut notes) {
                Ok(Some(v)) => out.push(v),
                Ok(None) => {}
                Err(why) => {
                    c.give_up(&why);
                    return None;
                }
            }
        }
    }
    for n in notes {
        c.changed("fields", &n, None);
    }
    if out.is_empty() {
        c.give_up("it declares no fields.");
        return None;
    }
    Some(out)
}

/// Sets `key` to the one ASCII character of `tag`, or keeps the node's
/// default (reported) when the source holds none or something longer.
pub fn one_char(c: &mut Ctx<'_, '_>, tag: &str, key: &str) {
    match c.text(tag) {
        Some(t) if t.len() == 1 && t.is_ascii() => c.set(key, t),
        Some(t) if !t.is_empty() => c.changed(
            tag,
            "it must be one character; the default is used",
            Some(t),
        ),
        _ => {}
    }
}

/// Reports every yes/no setting of `tags` that is on, as left out with
/// `why`.
pub fn drop_flags(c: &mut Ctx<'_, '_>, node: Node<'_, '_>, tags: &[&str], why: &str) {
    for t in tags {
        if xml::flag(node, t) {
            c.dropped(t, why);
        }
    }
}

/// Reports every text setting of `tags` that is set, as left out with
/// `why`.
pub fn drop_texts(c: &mut Ctx<'_, '_>, node: Node<'_, '_>, tags: &[&str], why: &str) {
    for t in tags {
        if xml::trimmed(node, t).is_some() {
            c.dropped(t, why);
        }
    }
}

#[cfg(test)]
#[path = "files_tests.rs"]
mod tests;
