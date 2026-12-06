//! `check_if_a_folder_is_empty` task: succeeds only when a folder exists and
//! contains no matching files (or entries).
//!
//! ```yaml
//! - id: inbox_clear
//!   type: check_if_a_folder_is_empty
//!   folder: inbox
//!   pattern: "*.csv"              # optional glob filter
//!   include_subfolders: false     # default false
//! ```

use std::path::Path;

use globset::{GlobBuilder, GlobMatcher};
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use super::handed_on;
use crate::registry::{Category, TaskSpec};
use crate::vfs::Place;
use crate::workflow::{Task, TaskContext, TaskFuture};

/// `check_if_a_folder_is_empty`: succeeds when the target folder is empty.
pub struct CheckIfFolderIsEmpty;

/// Config of [`CheckIfFolderIsEmpty`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct CheckIfFolderIsEmptyConfig {
    /// Folder to inspect (relative to the workflow's folder, or absolute).
    pub folder: String,
    /// Optional filename glob filter (e.g. `"*.csv"`). When set, only matching
    /// files count as non-empty.
    #[serde(default)]
    pub pattern: Option<String>,
    /// Recursively inspect subfolders (default `false`).
    #[serde(default)]
    pub include_subfolders: bool,
    /// When `true` (or when `pattern` is set), empty subdirectories are ignored
    /// and only files count (default `false`).
    #[serde(default)]
    pub limit_files: bool,
}

impl TaskSpec for CheckIfFolderIsEmpty {
    const TYPE: &'static str = "check_if_a_folder_is_empty";
    const CATEGORY: Category = Category::Conditions;
    const ICON: &'static str = "folder-check";
    type Config = CheckIfFolderIsEmptyConfig;
    const DESCRIPTION: &'static str =
        "Succeeds only when a folder exists and contains no matching files or entries.";
    const EXAMPLE: &'static str = r#"- id: inbox_clear
  type: check_if_a_folder_is_empty
  folder: inbox
  pattern: "*.csv"
"#;

    /// Validates `folder` and compiles optional `pattern`.
    fn build(c: Self::Config) -> Result<Box<dyn Task>, Diagnostic> {
        if c.folder.trim().is_empty() {
            return Err(Diagnostic::error("\"folder\" can't be empty.")
                .at_path(KeyPath::root().key("folder")));
        }
        let matcher = c
            .pattern
            .as_deref()
            .map(|p| {
                GlobBuilder::new(p)
                    .literal_separator(true)
                    .build()
                    .map(|g| g.compile_matcher())
                    .map_err(|e| {
                        Diagnostic::error(format!("\"{p}\" isn't a valid glob pattern."))
                            .with_detail(e.to_string())
                            .at_path(KeyPath::root().key("pattern"))
                    })
            })
            .transpose()?;
        Ok(Box::new(Checker {
            folder: c.folder,
            matcher,
            include_subfolders: c.include_subfolders,
            limit_files: c.limit_files,
        }))
    }
}

/// Runnable [`CheckIfFolderIsEmpty`].
struct Checker {
    /// Target folder path.
    folder: String,
    /// Optional compiled glob matcher.
    matcher: Option<GlobMatcher>,
    /// Recurse into subdirectories.
    include_subfolders: bool,
    /// Only consider files (ignore empty subdirectories).
    limit_files: bool,
}

impl Task for Checker {
    /// Checks whether the folder is empty and hands the previous result on when it is.
    fn run(&self, cx: TaskContext) -> TaskFuture {
        let folder = self.folder.clone();
        let matcher = self.matcher.clone();
        let recursive = self.include_subfolders;
        let files_only = self.limit_files || matcher.is_some();
        Box::pin(async move {
            let place = cx.vars.place(&folder, None)?;
            let Place::Local(dir) = place else {
                return Err(Diagnostic::error(
                    "\"check_if_a_folder_is_empty\" requires a local folder path.",
                )
                .at_path(KeyPath::root().key("folder")));
            };
            if !dir.exists() {
                return Err(
                    Diagnostic::error(format!("Folder \"{folder}\" was not found."))
                        .with_detail(dir.display().to_string()),
                );
            }
            if !dir.is_dir() {
                return Err(Diagnostic::error(format!("\"{folder}\" is not a folder."))
                    .with_detail(dir.display().to_string()));
            }
            if let Some(found) = first_match(&dir, matcher.as_ref(), recursive, files_only)? {
                return Err(Diagnostic::error(format!(
                    "Folder \"{folder}\" is not empty (found \"{}\").",
                    found.display()
                )));
            }
            Ok(handed_on(&cx))
        })
    }
}

/// Returns the first matching entry in `dir`, or `None` when empty.
fn first_match(
    dir: &Path,
    matcher: Option<&GlobMatcher>,
    recursive: bool,
    files_only: bool,
) -> Result<Option<std::path::PathBuf>, Diagnostic> {
    let entries = std::fs::read_dir(dir).map_err(|e| {
        Diagnostic::error(format!("Could not read folder \"{}\".", dir.display()))
            .with_detail(e.to_string())
    })?;
    for entry in entries {
        let entry = entry.map_err(|e| {
            Diagnostic::error(format!("Could not read entry in \"{}\".", dir.display()))
                .with_detail(e.to_string())
        })?;
        let path = entry.path();
        if path.is_dir() {
            if !files_only {
                return Ok(Some(path));
            }
            if recursive && let Some(found) = first_match(&path, matcher, recursive, files_only)? {
                return Ok(Some(found));
            }
        } else {
            let matches = match matcher {
                None => true,
                Some(m) => path
                    .file_name()
                    .and_then(|n| n.to_str())
                    .is_some_and(|n| m.is_match(n)),
            };
            if matches {
                return Ok(Some(path));
            }
        }
    }
    Ok(None)
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::report::RunStatus;
    use crate::tasks::testing::{error, project, run};

    /// Config validation catches blank folder and invalid glob.
    #[test]
    fn checks_config() {
        let (_, p) = error::<CheckIfFolderIsEmpty>(json!({ "folder": " " }));
        assert_eq!(p, "folder");
        let (_, p) = error::<CheckIfFolderIsEmpty>(json!({ "folder": "x", "pattern": "[bad" }));
        assert_eq!(p, "pattern");
    }

    /// Succeeds on an empty folder (or when pattern matches nothing) and fails when non-empty.
    #[tokio::test]
    async fn checks_empty_and_non_empty_folders() {
        let dir = project("folder_empty", &[]);
        let target = dir.join("inbox");
        std::fs::create_dir_all(&target).expect("mkdir");

        let r = run(
            &dir,
            "{ id: t, type: check_if_a_folder_is_empty, folder: inbox }",
        )
        .await;
        assert_eq!(r.status, RunStatus::Succeeded);

        std::fs::write(target.join("a.txt"), "hi").expect("write");
        let r = run(
            &dir,
            "{ id: t, type: check_if_a_folder_is_empty, folder: inbox }",
        )
        .await;
        assert_eq!(r.status, RunStatus::Failed);

        // Pattern `*.csv` ignores `a.txt` => empty!
        let r = run(
            &dir,
            "{ id: t, type: check_if_a_folder_is_empty, folder: inbox, pattern: '*.csv' }",
        )
        .await;
        assert_eq!(r.status, RunStatus::Succeeded);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
