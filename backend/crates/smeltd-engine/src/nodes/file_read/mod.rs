//! Machinery shared by the nodes that read records from files: finding and
//! opening files, reading them in chunks, and typing text values.

mod archive;
mod source;
#[cfg(test)]
pub(crate) mod tests;
mod typing;

use arrow_schema::ArrowError;
use smeltd_core::{Diagnostic, KeyPath};

#[cfg(test)]
pub(crate) use source::io_problem;
pub(crate) use source::{
    check_is_file, check_pattern, exists, find, find_files, is_gzip, open, open_raw,
};
pub(crate) use typing::{Origin, TextField, Typing, arrow_problem, check_fields, keep_mask};

/// Read size used by file nodes: large enough that per-read overhead
/// disappears, small enough to keep memory flat.
pub(crate) const CHUNK_BYTES: usize = 256 * 1024;

/// Checks the `file` key: a name is set and, when it is a pattern such as
/// `*.txt`, the pattern compiles.
///
/// # Errors
/// An empty name or a bad pattern, pointed at `file`.
pub(crate) fn check_file(file: &str) -> Result<(), Diagnostic> {
    let at = KeyPath::root().key("file");
    if file.trim().is_empty() {
        return Err(Diagnostic::error("\"file\" needs a file name.").at_path(at));
    }
    crate::vfs::check_name(file, at.clone())?;
    source::check_pattern(file).map_err(|d| d.at_path(at))
}

/// Checks the `file_name_field` key: a name, and not one of `fields`.
///
/// # Errors
/// Pointed at `file_name_field`.
pub(crate) fn check_name_field<'a>(
    name: &str,
    fields: impl IntoIterator<Item = &'a str>,
) -> Result<(), Diagnostic> {
    let at = KeyPath::root().key("file_name_field");
    if name.trim().is_empty() {
        return Err(Diagnostic::error("\"file_name_field\" needs a field name.").at_path(at));
    }
    if fields.into_iter().any(|f| f == name) {
        return Err(Diagnostic::error(format!(
            "\"{name}\" is already one of the fields; pick another name for the file name."
        ))
        .at_path(at));
    }
    Ok(())
}

/// The single ASCII character `s` set under `key`.
///
/// # Errors
/// Anything but one ASCII character, pointed at `key`.
pub(crate) fn one_ascii(s: &str, key: &str) -> Result<u8, Diagnostic> {
    match s.as_bytes() {
        [b] if b.is_ascii() => Ok(*b),
        _ => Err(Diagnostic::error(format!(
            "\"{key}\" must be exactly one ASCII character, such as , or ; or a tab."
        ))
        .with_detail(format!("got {s:?}"))
        .at_path(KeyPath::root().key(key))),
    }
}

/// User-facing form of a parse error in `file`, read as `what` (e.g. "CSV").
pub(crate) fn parse_problem(file: &str, e: &ArrowError, what: &str) -> Diagnostic {
    let detail = e.to_string();
    let summary = if detail.contains("incorrect number of fields") {
        format!("A record in \"{file}\" has the wrong number of values.")
    } else {
        format!("\"{file}\" can't be read as {what}.")
    };
    Diagnostic::error(summary).with_detail(detail)
}
