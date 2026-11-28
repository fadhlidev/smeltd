//! `smeltd fmt`: rewrites a definition file in canonical form so diffs stay
//! small and reviewable.
//!
//! Two steps on the same comment-preserving syntax tree:
//! 1. Known mappings (top level, steps, links, edges, parameter declarations)
//!    get their keys in canonical order ([`order`]); comments and blank lines
//!    move with their key ([`rebuild`]). Step configs and layout are not
//!    reordered: their order is the author's.
//! 2. `pretty_yaml` normalises indentation, spacing and quotes.
//!
//! The result is read back and compared with the original. If the values
//! differ (for example an alias would now come before its anchor), the file
//! is refused rather than rewritten.

mod order;
mod rebuild;
mod write;

pub use write::to_yaml;

use serde_value::Value;
use smeltd_core::Diagnostic;

/// Returns `src` in canonical form.
///
/// # Errors
/// A [`Diagnostic`] error when `src` is not valid YAML (with its position) or
/// when formatting would change what the file means.
pub fn format(src: &str) -> Result<String, Diagnostic> {
    let before = read(src)?;
    if src.trim().is_empty() {
        return Ok(String::new());
    }
    let tree = yaml_parser::parse(src).map_err(|e| unreadable(&e, src))?;
    let ordered = rebuild::render(&tree, src);
    let out = pretty_yaml::format_text(&ordered, &options()).map_err(|e| changed(e.message()))?;
    match read(&out) {
        Ok(after) if after == before => Ok(out),
        Ok(_) => Err(changed("the formatted document holds different values")),
        Err(d) => Err(changed(d.detail.as_deref().unwrap_or(&d.summary))),
    }
}

/// Reads `src` with the loader's YAML settings, so "same values" means the
/// same thing to `fmt` as to `run`.
fn read(src: &str) -> Result<Value, Diagnostic> {
    serde_saphyr::from_str_with_options::<Value>(src, crate::load::yaml_options())
        .map_err(|e| crate::load::syntax(&e))
}

/// Printer settings: two-space indent, `- ` items indented under their key,
/// double quotes unless the text holds one.
fn options() -> pretty_yaml::config::FormatOptions {
    pretty_yaml::config::FormatOptions::default()
}

/// Valid YAML the syntax tree can't represent: nothing is rewritten.
fn unreadable(e: &yaml_parser::SyntaxError, src: &str) -> Diagnostic {
    let at = src.get(..e.offset()).unwrap_or_default();
    let line = at.matches('\n').count() + 1;
    let column = at.rfind('\n').map_or(at.len(), |nl| at.len() - nl - 1) + 1;
    let d = Diagnostic::error("This file's YAML layout can't be formatted. It was left as it is.")
        .with_detail(e.message().to_owned());
    match (u32::try_from(line), u32::try_from(column)) {
        (Ok(line), Ok(column)) => d.at_line_col(line, column),
        _ => d,
    }
}

/// Formatting would change the values in the file: nothing is rewritten.
fn changed(detail: &str) -> Diagnostic {
    Diagnostic::error(
        "Can't format this file without changing what it means. It was left as it is.",
    )
    .with_detail(detail.to_owned())
}

#[cfg(test)]
mod tests;
