//! Prints problems found in definition files for people at a terminal.
//!
//! One block per problem: the plain summary first, with `file:line:col` when
//! known, then the technical detail on a `cause:` line. Example:
//!
//! ```text
//! error: Node "gen": "times" must be a whole number, but it is the text "many".
//!   --> flows/daily.pipeline.yaml:12:12 (nodes[0].times)
//!   cause: node `gen` (repeat): times: invalid type: string "many", expected u32
//! ```

use std::io::{self, Write};
use std::path::Path;

use smeltd_core::{Diagnostic, Diagnostics};

/// Writes every problem in `issues` for `file`, errors and warnings alike.
///
/// # Errors
/// Only if writing to `out` fails.
pub fn issues(file: &Path, issues: &Diagnostics, out: &mut impl Write) -> io::Result<()> {
    issues.iter().try_for_each(|d| issue(file, d, out))
}

/// Writes one problem as described in the module docs.
fn issue(file: &Path, d: &Diagnostic, out: &mut impl Write) -> io::Result<()> {
    writeln!(out, "{}: {}", d.severity, d.summary)?;
    let at = &d.location;
    let mut place = file.display().to_string();
    if let (Some(line), Some(col)) = (at.line, at.column) {
        place.push_str(&format!(":{line}:{col}"));
    }
    match (&at.path, &at.step) {
        (Some(path), _) if !path.is_root() => place.push_str(&format!(" ({path})")),
        (_, Some(step)) => place.push_str(&format!(" (step {step})")),
        _ => {}
    }
    writeln!(out, "  --> {place}")?;
    if let Some(detail) = &d.detail {
        writeln!(out, "  cause: {detail}")?;
    }
    Ok(())
}

/// One-line count such as `2 errors, 1 warning`, or `no problems`.
pub fn counts(issues: &Diagnostics) -> String {
    let plural = |n: usize, word: &str| format!("{n} {word}{}", if n == 1 { "" } else { "s" });
    match (issues.error_count(), issues.warning_count()) {
        (0, 0) => "no problems".to_owned(),
        (e, 0) => plural(e, "error"),
        (0, w) => plural(w, "warning"),
        (e, w) => format!("{}, {}", plural(e, "error"), plural(w, "warning")),
    }
}

#[cfg(test)]
mod tests {
    use smeltd_core::KeyPath;

    use super::*;

    /// Renders `ds` for `x.yaml` into a string.
    fn text(ds: &Diagnostics) -> String {
        let mut out = Vec::new();
        issues(Path::new("x.yaml"), ds, &mut out).expect("write");
        String::from_utf8(out).expect("utf8")
    }

    /// Summary first, then place with line/col and path, then the cause.
    #[test]
    fn renders_summary_place_and_cause() {
        let d = Diagnostic::error("Missing \"name\".")
            .with_detail("missing field `name`")
            .at_path(KeyPath::root().key("nodes").index(0))
            .at_line_col(3, 5);
        assert_eq!(
            text(&d.into()),
            "error: Missing \"name\".\n  --> x.yaml:3:5 (nodes[0])\n  cause: missing field `name`\n"
        );
    }

    /// Without a position the file alone is named; a step id is used when there is no path.
    #[test]
    fn renders_partial_locations() {
        let ds: Diagnostics = [
            Diagnostic::warning("Looks odd."),
            Diagnostic::error("Bad.").at_step("gen"),
        ]
        .into_iter()
        .collect();
        assert_eq!(
            text(&ds),
            "warning: Looks odd.\n  --> x.yaml\nerror: Bad.\n  --> x.yaml (step gen)\n"
        );
    }

    /// Counts read naturally in every combination.
    #[test]
    fn counts_errors_and_warnings() {
        let e = || Diagnostic::error("e");
        let w = || Diagnostic::warning("w");
        let c = |v: Vec<Diagnostic>| counts(&v.into_iter().collect());
        assert_eq!(c(vec![]), "no problems");
        assert_eq!(c(vec![e()]), "1 error");
        assert_eq!(c(vec![w(), w()]), "2 warnings");
        assert_eq!(c(vec![e(), e(), w()]), "2 errors, 1 warning");
    }
}
