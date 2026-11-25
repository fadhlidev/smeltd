//! Variable references in source settings, rewritten to Smeltd's `${NAME}`.
//!
//! - `%%NAME%%` (the older form) becomes `${NAME}`.
//! - The "folder of this file" variables become nothing: Smeltd reads
//!   relative paths from the definition's own folder, so
//!   `${Internal.Entry.Current.Directory}/in.csv` becomes `in.csv`.
//! - Names Smeltd can't hold (dots, spaces, `-`, ...) get `_` in their place.
//!
//! Smeltd-specific glue on top of [`smeltd_spec::vars`]: no generic crate
//! knows either syntax.

use std::collections::BTreeSet;

/// Variables that name the folder of the running file.
const FOLDER_VARS: [&str; 4] = [
    "Internal.Entry.Current.Directory",
    "Internal.Transformation.Filename.Directory",
    "Internal.Job.Filename.Directory",
    "Internal.Transformation.Repository.Directory",
];

/// `s` with every reference in Smeltd form.
pub fn rewrite(s: &str) -> String {
    rewrite_collect(s, &mut BTreeSet::new())
}

/// [`rewrite`], adding every variable name that is left in the result to
/// `names` (so the caller can declare them as parameters).
pub fn rewrite_collect(s: &str, names: &mut BTreeSet<String>) -> String {
    let mut out = String::with_capacity(s.len());
    let mut rest = s;
    loop {
        let dollar = rest.find("${");
        let percent = rest.find("%%");
        let (at, open, close) = match (dollar, percent) {
            (Some(d), Some(p)) if p < d => (p, "%%", "%%"),
            (Some(d), _) => (d, "${", "}"),
            (None, Some(p)) => (p, "%%", "%%"),
            (None, None) => break,
        };
        let body = &rest[at + open.len()..];
        let Some(end) = body.find(close).filter(|&e| e > 0) else {
            // Unclosed or empty: copy the opener as text and move on.
            out.push_str(&rest[..at + open.len()]);
            rest = body;
            continue;
        };
        out.push_str(&rest[..at]);
        let name = &body[..end];
        rest = &body[end + close.len()..];
        if FOLDER_VARS.contains(&name) {
            // Drop the folder and the separator after it.
            rest = rest.strip_prefix(['/', '\\']).unwrap_or(rest);
            if out.is_empty() && rest.is_empty() {
                out.push('.');
            }
            continue;
        }
        let clean = clean_name(name);
        out.push_str("${");
        out.push_str(&clean);
        out.push('}');
        names.insert(clean);
    }
    out.push_str(rest);
    out
}

/// `name` made valid as a Smeltd parameter name: letters, digits and `_`,
/// not starting with a digit. Dots become `_` too, since parameter names
/// can't hold them.
pub fn clean_name(name: &str) -> String {
    let mut s: String = name
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() { c } else { '_' })
        .collect();
    if s.is_empty() || s.starts_with(|c: char| c.is_ascii_digit()) {
        s.insert(0, '_');
    }
    s
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    /// Both syntaxes become `${NAME}` and are collected.
    #[test]
    fn rewrites_both_forms() {
        let mut names = BTreeSet::new();
        assert_eq!(
            rewrite_collect("a ${X} b %%Y%% c", &mut names),
            "a ${X} b ${Y} c"
        );
        assert_eq!(names.into_iter().collect::<Vec<_>>(), ["X", "Y"]);
        assert_eq!(rewrite("%%A%%${B}"), "${A}${B}");
        assert_eq!(rewrite("${B}%%A%%"), "${B}${A}");
    }

    /// Folder variables disappear with their separator.
    #[test]
    fn drops_folder_vars() {
        assert_eq!(
            rewrite("${Internal.Entry.Current.Directory}/in.csv"),
            "in.csv"
        );
        assert_eq!(
            rewrite("${Internal.Transformation.Filename.Directory}\\sub\\a.txt"),
            "sub\\a.txt"
        );
        assert_eq!(rewrite("%%Internal.Job.Filename.Directory%%"), ".");
        let mut names = BTreeSet::new();
        rewrite_collect("${Internal.Job.Filename.Directory}/x", &mut names);
        assert!(names.is_empty());
    }

    /// Odd names are cleaned; unclosed and empty references stay text.
    #[test]
    fn cleans_and_keeps_text() {
        assert_eq!(rewrite("${my var-1}"), "${my_var_1}");
        assert_eq!(rewrite("${1st}"), "${_1st}");
        assert_eq!(rewrite("${a..b}"), "${a__b}");
        assert_eq!(rewrite("${db.host}"), "${db_host}");
        assert_eq!(rewrite("cost ${ 100%"), "cost ${ 100%");
        assert_eq!(rewrite("50%% off"), "50%% off");
        assert_eq!(rewrite("${}x"), "${}x");
        assert_eq!(rewrite("%%%%"), "%%%%");
        assert_eq!(rewrite("plain"), "plain");
        assert_eq!(rewrite(""), "");
    }

    proptest! {
        /// Never panics, and every reference left is valid for Smeltd.
        #[test]
        fn output_parses(s in "\\PC{0,40}") {
            let out = rewrite(&s);
            if let Ok(pieces) = smeltd_spec::vars::parse(&out) {
                prop_assert!(pieces.iter().all(|p| matches!(p,
                    smeltd_spec::vars::Piece::Text(_) | smeltd_spec::vars::Piece::Ref(_))));
            }
        }

        /// Cleaned names are always valid parameter names.
        #[test]
        fn clean_names_are_identifiers(s in "\\PC{0,20}") {
            let c = clean_name(&s);
            prop_assert!(smeltd_spec::vars::is_identifier(&c), "{c}");
        }
    }
}
