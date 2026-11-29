//! `file_exists` and `files_exist` tasks: check that files are there.
//!
//! ```yaml
//! - id: got_input
//!   type: file_exists
//!   file: in/orders.csv
//! - id: got_all
//!   type: files_exist
//!   files: [in/orders.csv, "in/lines-*.csv"]
//! ```
//!
//! The task succeeds when every file is there and fails naming the first
//! one that isn't, so `on_success` and `on_failure` edges pick the next
//! task. A name whose last part is a pattern (`*.csv`) needs at least one
//! matching file. Relative names start at the workflow's folder; remote
//! names (`s3://...`) log in with `storage`. The files found are added to
//! the previous result, for a later task to use.

use std::path::PathBuf;

use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use crate::nodes::file_read::{check_is_file, check_pattern, find};
use crate::registry::{Category, TaskSpec};
use crate::workflow::{Task, TaskContext, TaskFuture};

/// `file_exists`: succeeds only when a file is there.
pub struct FileExists;

/// Config of [`FileExists`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct FileExistsConfig {
    /// File name, or a pattern such as `in/*.csv`.
    pub file: String,
    /// Login for remote files (`s3://`, `gs://`, `azblob://`, `ftp://`,
    /// `sftp://`, `http://`): the name of a file in the project's `storages/` folder.
    /// Left out, the environment's default login is used.
    #[serde(default)]
    pub storage: Option<crate::vfs::StorageRef>,
}

/// `files_exist`: succeeds only when every file is there.
pub struct FilesExist;

/// Config of [`FilesExist`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct FilesExistConfig {
    /// File names or patterns, all needed.
    pub files: Vec<String>,
    /// Login for remote files (`s3://`, `gs://`, `azblob://`, `ftp://`,
    /// `sftp://`, `http://`): the name of a file in the project's `storages/` folder.
    /// Left out, the environment's default login is used.
    #[serde(default)]
    pub storage: Option<crate::vfs::StorageRef>,
}

/// Runnable check of the configured names, with the storage remote ones
/// log in with.
struct Check(Vec<String>, Option<crate::vfs::StorageRef>);

impl TaskSpec for FileExists {
    const TYPE: &'static str = "file_exists";
    const CATEGORY: Category = Category::Conditions;
    const ICON: &'static str = "file-check";
    type Config = FileExistsConfig;
    const DESCRIPTION: &'static str = "Check that files are there.";
    const EXAMPLE: &'static str = r#"- id: got_input
  type: file_exists
  file: in/orders.csv
"#;

    /// Checks the name and its pattern.
    fn build(c: FileExistsConfig) -> Result<Box<dyn Task>, Diagnostic> {
        check_name(&c.file, KeyPath::root().key("file"))?;
        Ok(Box::new(Check(vec![c.file], c.storage)))
    }
}

impl TaskSpec for FilesExist {
    const TYPE: &'static str = "files_exist";
    const CATEGORY: Category = Category::Conditions;
    const ICON: &'static str = "files";
    type Config = FilesExistConfig;
    const DESCRIPTION: &'static str = "Succeeds only when every file is there.";
    const EXAMPLE: &'static str = r#"- id: got_all
  type: files_exist
  files: [in/orders.csv, "in/lines-*.csv"]
"#;

    /// Checks there is at least one name, and each name and pattern.
    fn build(c: FilesExistConfig) -> Result<Box<dyn Task>, Diagnostic> {
        let root = KeyPath::root().key("files");
        if c.files.is_empty() {
            return Err(Diagnostic::error("Add at least one file.").at_path(root));
        }
        for (i, f) in c.files.iter().enumerate() {
            check_name(f, root.clone().index(i))?;
        }
        Ok(Box::new(Check(c.files, c.storage)))
    }
}

/// A file name must not be blank, and a pattern must compile.
///
/// # Errors
/// Either problem, at `at`.
fn check_name(file: &str, at: KeyPath) -> Result<(), Diagnostic> {
    if file.trim().is_empty() {
        return Err(Diagnostic::error("Say which file to check.").at_path(at));
    }
    crate::vfs::check_name(file, at.clone())?;
    check_pattern(file).map_err(|d| d.at_path(at))
}

impl Check {
    /// Every file the names stand for, after checking each is there.
    /// `storage` goes with remote names only, so local and remote names
    /// can be checked together.
    ///
    /// # Errors
    /// The first missing file (or pattern without a match).
    async fn found(
        names: Vec<String>,
        storage: Option<&crate::vfs::StorageRef>,
        cx: &TaskContext,
    ) -> Result<Vec<PathBuf>, Diagnostic> {
        let mut found = Vec::new();
        for name in &names {
            let storage = storage.filter(|_| crate::vfs::is_remote(name));
            let place = cx.vars.place(name, storage)?;
            for p in find(name, &place).await? {
                check_is_file(name, &p).await?;
                found.push(PathBuf::from(p.shown()));
            }
        }
        Ok(found)
    }
}

impl Task for Check {
    /// Succeeds with the previous result plus the files found.
    fn run(&self, cx: TaskContext) -> TaskFuture {
        let (names, storage) = (self.0.clone(), self.1.clone());
        Box::pin(async move {
            let found = Check::found(names, storage.as_ref(), &cx).await?;
            let mut result = super::handed_on(&cx);
            result.files.extend(found);
            Ok(result)
        })
    }
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use super::*;

    /// Summary and config path of the build problem.
    fn error<T: TaskSpec>(config: Value) -> (String, String) {
        let c = serde_json::from_value(config).expect("config shape");
        match T::build(c) {
            Ok(_) => panic!("expected an error"),
            Err(d) => (d.summary, d.location.path.expect("path").to_string()),
        }
    }

    /// Blank names, bad patterns and an empty list are found while building.
    #[test]
    fn build_errors() {
        let (msg, at) = error::<FileExists>(json!({"file": " "}));
        assert_eq!(
            (msg.as_str(), at.as_str()),
            ("Say which file to check.", "file")
        );
        let (msg, at) = error::<FileExists>(json!({"file": "in/[a.csv"}));
        assert!(msg.contains("isn't a valid file name pattern"), "{msg}");
        assert_eq!(at, "file");
        let (msg, at) = error::<FilesExist>(json!({"files": []}));
        assert_eq!(
            (msg.as_str(), at.as_str()),
            ("Add at least one file.", "files")
        );
        let (_, at) = error::<FilesExist>(json!({"files": ["a", ""]}));
        assert_eq!(at, "files[1]");
        assert!(
            FilesExist::build(serde_json::from_value(json!({"files": ["*.csv"]})).expect("shape"))
                .is_ok()
        );
    }
}
