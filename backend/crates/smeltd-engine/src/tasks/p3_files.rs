//! P3 file-management workflow tasks: `file_compare`, `compare_folders`,
//! `convert_file_between_windows_and_unix`, and `delete_filenames_from_result`.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use regex::Regex;
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use super::handed_on;
use crate::registry::{Category, TaskSpec};
use crate::workflow::{Task, TaskContext, TaskFuture};

/// `file_compare`: succeeds when two local files have identical contents.
pub struct FileCompare;

/// Config of [`FileCompare`].
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct FileCompareConfig {
    /// First file path.
    pub file1: String,
    /// Second file path.
    pub file2: String,
}

impl TaskSpec for FileCompare {
    const TYPE: &'static str = "file_compare";
    const CATEGORY: Category = Category::Conditions;
    const ICON: &'static str = "file-diff";
    type Config = FileCompareConfig;
    const DESCRIPTION: &'static str =
        "Compares two files byte-for-byte and succeeds only when their contents are identical.";
    const EXAMPLE: &'static str = r#"- id: cmp_files
  type: file_compare
  file1: out/actual.csv
  file2: expected/golden.csv
"#;

    /// Validates non-blank `file1` and `file2`.
    fn build(c: Self::Config) -> Result<Box<dyn Task>, Diagnostic> {
        if c.file1.trim().is_empty() {
            return Err(Diagnostic::error("`file1` must not be blank.")
                .at_path(KeyPath::root().key("file1")));
        }
        if c.file2.trim().is_empty() {
            return Err(Diagnostic::error("`file2` must not be blank.")
                .at_path(KeyPath::root().key("file2")));
        }
        Ok(Box::new(FileCompareRunner(c)))
    }
}

/// Runnable [`FileCompare`].
struct FileCompareRunner(FileCompareConfig);

impl Task for FileCompareRunner {
    /// Reads both files and fails if their bytes differ.
    fn run(&self, cx: TaskContext) -> TaskFuture {
        let cfg = self.0.clone();
        Box::pin(async move {
            let p1 = PathBuf::from(cx.vars.place(&cfg.file1, None)?.shown());
            let p2 = PathBuf::from(cx.vars.place(&cfg.file2, None)?.shown());
            let b1 = std::fs::read(&p1)
                .map_err(|e| Diagnostic::error(format!("Cannot read \"{}\": {e}", p1.display())))?;
            let b2 = std::fs::read(&p2)
                .map_err(|e| Diagnostic::error(format!("Cannot read \"{}\": {e}", p2.display())))?;
            if b1 != b2 {
                return Err(Diagnostic::error(format!(
                    "Files \"{}\" and \"{}\" differ.",
                    p1.display(),
                    p2.display()
                )));
            }
            Ok(handed_on(&cx))
        })
    }
}

/// `compare_folders`: succeeds when two folders contain the same relative files with identical contents.
pub struct CompareFolders;

/// Config of [`CompareFolders`].
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct CompareFoldersConfig {
    /// First directory path.
    pub folder1: String,
    /// Second directory path.
    pub folder2: String,
    /// Compare file contents in addition to filenames (default `true`).
    #[serde(default = "default_true")]
    pub compare_contents: bool,
}

/// Default `true`.
fn default_true() -> bool {
    true
}

impl TaskSpec for CompareFolders {
    const TYPE: &'static str = "compare_folders";
    const CATEGORY: Category = Category::Conditions;
    const ICON: &'static str = "folders";
    type Config = CompareFoldersConfig;
    const DESCRIPTION: &'static str = "Compares two folders recursively (file names and optionally contents) and succeeds when identical.";
    const EXAMPLE: &'static str = r#"- id: cmp_dirs
  type: compare_folders
  folder1: out/dir_a
  folder2: out/dir_b
"#;

    /// Validates non-blank `folder1` and `folder2`.
    fn build(c: Self::Config) -> Result<Box<dyn Task>, Diagnostic> {
        if c.folder1.trim().is_empty() {
            return Err(Diagnostic::error("`folder1` must not be blank.")
                .at_path(KeyPath::root().key("folder1")));
        }
        if c.folder2.trim().is_empty() {
            return Err(Diagnostic::error("`folder2` must not be blank.")
                .at_path(KeyPath::root().key("folder2")));
        }
        Ok(Box::new(CompareFoldersRunner(c)))
    }
}

/// Recursively collects relative file paths under `root`.
fn walk_rel_files(
    root: &Path,
    cur: &Path,
    out: &mut BTreeMap<PathBuf, PathBuf>,
) -> Result<(), Diagnostic> {
    for entry in std::fs::read_dir(cur)
        .map_err(|e| Diagnostic::error(format!("Cannot read \"{}\": {e}", cur.display())))?
    {
        let entry = entry.map_err(|e| Diagnostic::error(e.to_string()))?;
        let path = entry.path();
        if path.is_dir() {
            walk_rel_files(root, &path, out)?;
        } else if path.is_file() {
            let rel = path.strip_prefix(root).unwrap_or(&path).to_path_buf();
            out.insert(rel, path);
        }
    }
    Ok(())
}

/// Runnable [`CompareFolders`].
struct CompareFoldersRunner(CompareFoldersConfig);

impl Task for CompareFoldersRunner {
    /// Compares file sets and optionally file bytes between `folder1` and `folder2`.
    fn run(&self, cx: TaskContext) -> TaskFuture {
        let cfg = self.0.clone();
        Box::pin(async move {
            let d1 = PathBuf::from(cx.vars.place(&cfg.folder1, None)?.shown());
            let d2 = PathBuf::from(cx.vars.place(&cfg.folder2, None)?.shown());
            let mut m1 = BTreeMap::new();
            let mut m2 = BTreeMap::new();
            walk_rel_files(&d1, &d1, &mut m1)?;
            walk_rel_files(&d2, &d2, &mut m2)?;

            if m1.len() != m2.len() || m1.keys().ne(m2.keys()) {
                return Err(Diagnostic::error(format!(
                    "Folders \"{}\" and \"{}\" have different file sets.",
                    d1.display(),
                    d2.display()
                )));
            }
            if cfg.compare_contents {
                for (rel, p1) in &m1 {
                    let p2 = &m2[rel];
                    let b1 = std::fs::read(p1).map_err(|e| Diagnostic::error(e.to_string()))?;
                    let b2 = std::fs::read(p2).map_err(|e| Diagnostic::error(e.to_string()))?;
                    if b1 != b2 {
                        return Err(Diagnostic::error(format!(
                            "File \"{}\" differs between folders.",
                            rel.display()
                        )));
                    }
                }
            }
            Ok(handed_on(&cx))
        })
    }
}

/// Target line-ending format for [`ConvertFileBetweenWindowsAndUnix`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum LineEndingTarget {
    /// Convert CRLF (`\r\n`) to Unix LF (`\n`).
    Unix,
    /// Convert LF (`\n`) to Windows CRLF (`\r\n`).
    Windows,
}

/// `convert_file_between_windows_and_unix`: converts line endings of a file in place or to `target`.
pub struct ConvertFileBetweenWindowsAndUnix;

/// Config of [`ConvertFileBetweenWindowsAndUnix`].
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ConvertFileBetweenWindowsAndUnixConfig {
    /// Source file path.
    pub source: String,
    /// Optional destination file path (overwrites `source` in place when omitted).
    #[serde(default)]
    pub target: Option<String>,
    /// Target line-ending style (`unix` or `windows`).
    pub to: LineEndingTarget,
}

impl TaskSpec for ConvertFileBetweenWindowsAndUnix {
    const TYPE: &'static str = "convert_file_between_windows_and_unix";
    const CATEGORY: Category = Category::General;
    const ICON: &'static str = "arrow-left-right";
    type Config = ConvertFileBetweenWindowsAndUnixConfig;
    const DESCRIPTION: &'static str =
        "Converts a text file's line endings between Windows (CRLF) and Unix (LF).";
    const EXAMPLE: &'static str = r#"- id: dos2unix
  type: convert_file_between_windows_and_unix
  source: data/export.csv
  to: unix
"#;

    /// Validates non-blank `source`.
    fn build(c: Self::Config) -> Result<Box<dyn Task>, Diagnostic> {
        if c.source.trim().is_empty() {
            return Err(Diagnostic::error("`source` must not be blank.")
                .at_path(KeyPath::root().key("source")));
        }
        Ok(Box::new(ConvertRunner(c)))
    }
}

/// Runnable [`ConvertFileBetweenWindowsAndUnix`].
struct ConvertRunner(ConvertFileBetweenWindowsAndUnixConfig);

impl Task for ConvertRunner {
    /// Reads `source`, normalizes line endings to `to`, and writes to `target` (or `source`).
    fn run(&self, cx: TaskContext) -> TaskFuture {
        let cfg = self.0.clone();
        Box::pin(async move {
            let src = PathBuf::from(cx.vars.place(&cfg.source, None)?.shown());
            let dst = match &cfg.target {
                Some(t) if !t.trim().is_empty() => PathBuf::from(cx.vars.place(t, None)?.shown()),
                _ => src.clone(),
            };
            let text = std::fs::read_to_string(&src).map_err(|e| {
                Diagnostic::error(format!("Cannot read \"{}\": {e}", src.display()))
            })?;
            let lf = text.replace("\r\n", "\n");
            let converted = match cfg.to {
                LineEndingTarget::Unix => lf,
                LineEndingTarget::Windows => lf.replace('\n', "\r\n"),
            };
            std::fs::write(&dst, converted).map_err(|e| {
                Diagnostic::error(format!("Cannot write \"{}\": {e}", dst.display()))
            })?;
            Ok(handed_on(&cx))
        })
    }
}

/// `delete_filenames_from_result`: removes matching filenames from the workflow's `result.files`.
pub struct DeleteFilenamesFromResult;

/// Config of [`DeleteFilenamesFromResult`].
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct DeleteFilenamesFromResultConfig {
    /// Optional regex; when set, only matching filenames are removed. When omitted, all filenames are cleared.
    #[serde(default)]
    pub wildcard: Option<String>,
}

impl TaskSpec for DeleteFilenamesFromResult {
    const TYPE: &'static str = "delete_filenames_from_result";
    const CATEGORY: Category = Category::General;
    const ICON: &'static str = "file-minus";
    type Config = DeleteFilenamesFromResultConfig;
    const DESCRIPTION: &'static str = "Removes filenames matching an optional regex (or all filenames) from the workflow's result file list.";
    const EXAMPLE: &'static str = r#"- id: clear_tmp_files
  type: delete_filenames_from_result
  wildcard: ".*\\.tmp$"
"#;

    /// Compiles optional `wildcard` regex.
    fn build(c: Self::Config) -> Result<Box<dyn Task>, Diagnostic> {
        let re = c
            .wildcard
            .as_deref()
            .filter(|s| !s.trim().is_empty())
            .map(|pat| {
                Regex::new(pat).map_err(|e| {
                    Diagnostic::error(format!("Invalid regex \"{pat}\": {e}"))
                        .at_path(KeyPath::root().key("wildcard"))
                })
            })
            .transpose()?;
        Ok(Box::new(DeleteResultFilesRunner(re)))
    }
}

/// Runnable [`DeleteFilenamesFromResult`].
struct DeleteResultFilesRunner(Option<Regex>);

impl Task for DeleteResultFilesRunner {
    /// Filters `out.files` in place and hands the updated result on.
    fn run(&self, cx: TaskContext) -> TaskFuture {
        let re = self.0.clone();
        Box::pin(async move {
            let mut out = handed_on(&cx);
            match re {
                Some(r) => out.files.retain(|f| !r.is_match(&f.to_string_lossy())),
                None => out.files.clear(),
            }
            Ok(out)
        })
    }
}

#[cfg(test)]
mod tests {
    use crate::report::RunStatus;
    use crate::tasks::testing::run;

    #[tokio::test]
    async fn file_compare_and_line_ending_conversion_work() {
        let dir = tempfile::tempdir().expect("tmp");
        let f1 = dir.path().join("a.txt");
        let f2 = dir.path().join("b.txt");
        std::fs::write(&f1, "one\r\ntwo\r\n").expect("w1");
        std::fs::write(&f2, "one\ntwo\n").expect("w2");

        let cmp_yaml = format!(
            "{{ id: t, type: file_compare, file1: \"{}\", file2: \"{}\" }}",
            f1.display(),
            f2.display()
        );
        assert_eq!(run(dir.path(), &cmp_yaml).await.status, RunStatus::Failed);

        let conv_yaml = format!(
            "{{ id: t, type: convert_file_between_windows_and_unix, source: \"{}\", to: unix }}",
            f1.display()
        );
        assert_eq!(
            run(dir.path(), &conv_yaml).await.status,
            RunStatus::Succeeded
        );
        assert_eq!(
            run(dir.path(), &cmp_yaml).await.status,
            RunStatus::Succeeded
        );
    }

    #[tokio::test]
    async fn compare_folders_and_delete_result_filenames_work() {
        let dir = tempfile::tempdir().expect("tmp");
        let d1 = dir.path().join("d1");
        let d2 = dir.path().join("d2");
        std::fs::create_dir_all(&d1).expect("d1");
        std::fs::create_dir_all(&d2).expect("d2");
        std::fs::write(d1.join("x.txt"), "same").expect("w1");
        std::fs::write(d2.join("x.txt"), "same").expect("w2");

        let cmp_yaml = format!(
            "{{ id: t, type: compare_folders, folder1: \"{}\", folder2: \"{}\" }}",
            d1.display(),
            d2.display()
        );
        assert_eq!(
            run(dir.path(), &cmp_yaml).await.status,
            RunStatus::Succeeded
        );

        let del_yaml = r#"{ id: t, type: delete_filenames_from_result, wildcard: "\\.tmp$" }"#;
        assert_eq!(run(dir.path(), del_yaml).await.status, RunStatus::Succeeded);
    }
}
