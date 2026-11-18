//! `smeltd fmt`: rewrites definition files in canonical form, or with
//! `--check` only reports the ones that aren't (for CI).

use std::io::Write;
use std::path::{Path, PathBuf};

use crate::exit::{Exit, Failure};
use crate::render;

/// What happened to one file.
#[derive(Debug, PartialEq, Eq)]
enum Outcome {
    /// Already canonical.
    Unchanged,
    /// Rewritten (or, with `--check`, would be).
    Changed,
    /// Couldn't be read or written.
    Unreadable,
    /// Not valid YAML, or formatting would change its meaning.
    Invalid,
}

/// Formats every file in `files`, printing `formatted FILE` for each one
/// rewritten (`would format FILE` with `check`) and reporting problems to `err`.
///
/// # Errors
/// After all files are done: exit 2 if any file is invalid, exit 1 if any is
/// unreadable or (with `check`) not formatted.
pub fn run(
    files: &[PathBuf],
    check: bool,
    out: &mut impl Write,
    err: &mut impl Write,
) -> anyhow::Result<()> {
    anyhow::ensure!(
        !files.is_empty(),
        "No files given. Pass one or more definition files."
    );
    let mut outcomes = Vec::with_capacity(files.len());
    for file in files {
        let outcome = one(file, check, err)?;
        if outcome == Outcome::Changed {
            let verb = if check { "would format" } else { "formatted" };
            writeln!(out, "{verb}  {}", file.display())?;
        }
        outcomes.push(outcome);
    }
    verdict(&outcomes, check)
}

/// Formats one file, writing it back unless `check`.
fn one(file: &Path, check: bool, err: &mut impl Write) -> anyhow::Result<Outcome> {
    let src = match std::fs::read_to_string(file) {
        Ok(src) => src,
        Err(e) => return io_problem(file, "read", &e, err),
    };
    let formatted = match smeltd_spec::fmt::format(&src) {
        Ok(text) => text,
        Err(d) => {
            render::issues(file, &d.into(), err)?;
            return Ok(Outcome::Invalid);
        }
    };
    if formatted == src {
        return Ok(Outcome::Unchanged);
    }
    if !check && let Err(e) = write(file, &formatted) {
        return io_problem(file, "write", &e, err);
    }
    Ok(Outcome::Changed)
}

/// Replaces `file` with `text` through a sibling temp file and a rename, so
/// a crash never leaves it half written.
fn write(file: &Path, text: &str) -> std::io::Result<()> {
    let mut tmp = file.as_os_str().to_owned();
    tmp.push(".smeltd-fmt");
    let tmp = PathBuf::from(tmp);
    std::fs::write(&tmp, text)?;
    std::fs::rename(&tmp, file).inspect_err(|_| {
        let _ = std::fs::remove_file(&tmp);
    })
}

/// Reports a file that couldn't be read or written.
fn io_problem(
    file: &Path,
    action: &str,
    e: &std::io::Error,
    err: &mut impl Write,
) -> anyhow::Result<Outcome> {
    writeln!(
        err,
        "error: Can't {action} this file.\n  --> {}\n  cause: {e}",
        file.display()
    )?;
    Ok(Outcome::Unreadable)
}

/// The command's result from every file's outcome.
fn verdict(outcomes: &[Outcome], check: bool) -> anyhow::Result<()> {
    let count = |o: &Outcome| outcomes.iter().filter(|x| *x == o).count();
    let (invalid, unreadable, changed) = (
        count(&Outcome::Invalid),
        count(&Outcome::Unreadable),
        count(&Outcome::Changed),
    );
    let total = outcomes.len();
    let files = |n: usize| format!("{n} of {total} file{}", if total == 1 { "" } else { "s" });
    if invalid + unreadable > 0 {
        let exit = if invalid > 0 {
            Exit::Invalid
        } else {
            Exit::Failed
        };
        let msg = format!(
            "{} can't be formatted. See the problems above.",
            files(invalid + unreadable)
        );
        return Err(Failure::error(exit, msg));
    }
    if check && changed > 0 {
        let msg = format!(
            "{} {} not formatted. Run `smeltd fmt` on them.",
            files(changed),
            if changed == 1 { "is" } else { "are" }
        );
        return Err(Failure::error(Exit::Failed, msg));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A fresh folder for one test.
    fn dir(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("smeltd-fmt-{}-{name}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("dir");
        dir
    }

    /// Runs the command and returns its result with captured stdout/stderr.
    fn capture(files: &[PathBuf], check: bool) -> (anyhow::Result<()>, String, String) {
        let (mut out, mut err) = (Vec::new(), Vec::new());
        let result = run(files, check, &mut out, &mut err);
        let text = |b: Vec<u8>| String::from_utf8(b).expect("utf8");
        (result, text(out), text(err))
    }

    /// Messy files are rewritten; formatted ones are left alone and silent.
    #[test]
    fn rewrites_messy_files() {
        let d = dir("rewrite");
        let messy = d.join("a.pipeline.yaml");
        let clean = d.join("b.pipeline.yaml");
        std::fs::write(&messy, "name: p\nkind:   Pipeline\n").expect("write");
        std::fs::write(&clean, "kind: Pipeline\n").expect("write");
        let (result, out, err) = capture(&[messy.clone(), clean.clone()], false);
        result.expect("fmt");
        assert_eq!(out, format!("formatted  {}\n", messy.display()));
        assert_eq!(err, "");
        let text = std::fs::read_to_string(&messy).expect("read");
        assert_eq!(text, "kind: Pipeline\nname: p\n");
        assert!(!d.join("a.pipeline.yaml.smeltd-fmt").exists());
    }

    /// `--check` reports without writing and fails with exit 1.
    #[test]
    fn check_reports_only() {
        let d = dir("check");
        let messy = d.join("a.yaml");
        std::fs::write(&messy, "name: p\nkind: Pipeline\n").expect("write");
        let (result, out, _) = capture(std::slice::from_ref(&messy), true);
        assert_eq!(out, format!("would format  {}\n", messy.display()));
        assert_eq!(crate::exit::code(&result), 1);
        assert_eq!(
            result.expect_err("check").to_string(),
            "1 of 1 file is not formatted. Run `smeltd fmt` on them."
        );
        let text = std::fs::read_to_string(&messy).expect("read");
        assert_eq!(text, "name: p\nkind: Pipeline\n");
        let clean = d.join("b.yaml");
        std::fs::write(&clean, "kind: Pipeline\n").expect("write");
        let (result, out, _) = capture(&[clean], true);
        result.expect("formatted");
        assert_eq!(out, "");
    }

    /// Invalid files exit 2, missing ones 1; every file is still handled.
    #[test]
    fn reports_problems_per_file() {
        let d = dir("bad");
        let bad = d.join("bad.yaml");
        let good = d.join("good.yaml");
        std::fs::write(&bad, "kind: [Pipeline\n").expect("write");
        std::fs::write(&good, "name: p\nkind: Pipeline\n").expect("write");
        let gone = d.join("gone.yaml");
        let (result, out, err) = capture(&[bad.clone(), gone.clone(), good], false);
        assert_eq!(crate::exit::code(&result), 2);
        assert_eq!(
            result.expect_err("bad").to_string(),
            "2 of 3 files can't be formatted. See the problems above."
        );
        assert_eq!(out.lines().count(), 1, "the good file is still formatted");
        assert!(err.contains("error: The file is not valid YAML"), "{err}");
        assert!(err.contains(&format!("--> {}", bad.display())), "{err}");
        assert!(err.contains("error: Can't read this file."), "{err}");
        assert_eq!(
            std::fs::read_to_string(&bad).expect("read"),
            "kind: [Pipeline\n"
        );
        let (result, _, _) = capture(&[gone], false);
        assert_eq!(crate::exit::code(&result), 1, "only unreadable files");
    }

    /// A file that can't be replaced is reported, not left half written.
    #[test]
    fn reports_write_failures() {
        let d = dir("write");
        let file = d.join("a.yaml");
        std::fs::write(&file, "name: p\nkind: Pipeline\n").expect("write");
        // A folder where the temp file goes makes the write fail.
        std::fs::create_dir_all(d.join("a.yaml.smeltd-fmt")).expect("block");
        let (result, _, err) = capture(&[file], false);
        assert_eq!(crate::exit::code(&result), 1);
        assert!(err.contains("error: Can't write this file."), "{err}");
    }

    /// No files is a usage error.
    #[test]
    fn needs_files() {
        let (result, _, _) = capture(&[], false);
        assert!(result.is_err());
    }
}
