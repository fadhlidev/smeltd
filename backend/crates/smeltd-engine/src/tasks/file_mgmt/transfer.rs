//! File copy, move, wait, and result-filename tasks: `copy_files`, `move_files`,
//! `add_filenames_to_result`, `process_result_filenames`, `wait_for_file`.

use std::time::{Duration, Instant};

use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use super::{collect_files, compile_glob, move_one, resolve_local, yes};
use crate::nodes::postgres::not_blank;
use crate::registry::{Category, TaskSpec};
use crate::tasks::handed_on;
use crate::workflow::{Task, TaskContext, TaskFuture};

/// `copy_files`: copies matching files to a destination folder.
pub struct CopyFiles;

/// Config of [`CopyFiles`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct CopyFilesConfig {
    /// Source file, folder, or glob pattern.
    pub source: String,
    /// Destination folder.
    pub destination: String,
    /// Optional filename glob filter.
    #[serde(default)]
    pub pattern: Option<String>,
    /// Recursively copy from subfolders (default `false`).
    #[serde(default)]
    pub include_subfolders: bool,
    /// Overwrite existing destination files (default `true`).
    #[serde(default = "yes")]
    pub overwrite: bool,
    /// Append copied destination paths to result files (default `false`).
    #[serde(default)]
    pub add_result_filenames: bool,
}

impl TaskSpec for CopyFiles {
    const TYPE: &'static str = "copy_files";
    const CATEGORY: Category = Category::General;
    const ICON: &'static str = "files";
    type Config = CopyFilesConfig;
    const DESCRIPTION: &'static str = "Copies matching files to a destination folder.";
    const EXAMPLE: &'static str =
        "- id: copy_in\n  type: copy_files\n  source: in/*.csv\n  destination: stage\n";

    /// Validates `source`, `destination`, and optional `pattern`.
    fn build(c: Self::Config) -> Result<Box<dyn Task>, Diagnostic> {
        not_blank("source", &c.source)?;
        not_blank("destination", &c.destination)?;
        let matcher = compile_glob(c.pattern.as_deref(), "pattern")?;
        Ok(Box::new(CopyFilesRunner {
            source: c.source,
            destination: c.destination,
            matcher,
            recursive: c.include_subfolders,
            overwrite: c.overwrite,
            add_result: c.add_result_filenames,
        }))
    }
}

/// Runnable [`CopyFiles`].
struct CopyFilesRunner {
    /// Source path or glob.
    source: String,
    /// Destination folder.
    destination: String,
    /// Optional compiled glob.
    matcher: Option<globset::GlobMatcher>,
    /// Recurse into subfolders.
    recursive: bool,
    /// Overwrite existing files.
    overwrite: bool,
    /// Add destination paths to result files.
    add_result: bool,
}

impl Task for CopyFilesRunner {
    /// Copies every matched file into `destination`.
    fn run(&self, cx: TaskContext) -> TaskFuture {
        let source = self.source.clone();
        let destination = self.destination.clone();
        let matcher = self.matcher.clone();
        let recursive = self.recursive;
        let overwrite = self.overwrite;
        let add_result = self.add_result;
        Box::pin(async move {
            let src = resolve_local(&cx, &source, "source")?;
            let dst_dir = resolve_local(&cx, &destination, "destination")?;
            std::fs::create_dir_all(&dst_dir).map_err(|e| {
                Diagnostic::error(format!("Could not create folder \"{destination}\"."))
                    .with_detail(e.to_string())
            })?;
            let mut files = Vec::new();
            collect_files(&src, matcher.as_ref(), recursive, &mut files)?;
            let mut out = handed_on(&cx);
            for f in files {
                let name = f
                    .file_name()
                    .ok_or_else(|| Diagnostic::error("Source path has no file name."))?;
                let target = dst_dir.join(name);
                if target.exists() && !overwrite {
                    return Err(Diagnostic::error(format!(
                        "Destination \"{}\" already exists and \"overwrite\" is false.",
                        target.display()
                    )));
                }
                std::fs::copy(&f, &target).map_err(|e| {
                    Diagnostic::error(format!(
                        "Could not copy \"{}\" to \"{}\".",
                        f.display(),
                        target.display()
                    ))
                    .with_detail(e.to_string())
                })?;
                if add_result {
                    out.files.push(target);
                }
            }
            Ok(out)
        })
    }
}

/// `move_files`: moves matching files to a destination folder.
pub struct MoveFiles;

/// Config of [`MoveFiles`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct MoveFilesConfig {
    /// Source file, folder, or glob pattern.
    pub source: String,
    /// Destination folder.
    pub destination: String,
    /// Optional filename glob filter.
    #[serde(default)]
    pub pattern: Option<String>,
    /// Recursively move matching files in subfolders (default `false`).
    #[serde(default)]
    pub include_subfolders: bool,
    /// Overwrite existing destination files (default `true`).
    #[serde(default = "yes")]
    pub overwrite: bool,
    /// Create missing destination folder (default `true`).
    #[serde(default = "yes")]
    pub create_destination_folder: bool,
}

impl TaskSpec for MoveFiles {
    const TYPE: &'static str = "move_files";
    const CATEGORY: Category = Category::General;
    const ICON: &'static str = "folder-input";
    type Config = MoveFilesConfig;
    const DESCRIPTION: &'static str = "Moves matching files to a destination folder.";
    const EXAMPLE: &'static str =
        "- id: archive_in\n  type: move_files\n  source: in/*.csv\n  destination: done\n";

    /// Validates `source`, `destination`, and optional `pattern`.
    fn build(c: Self::Config) -> Result<Box<dyn Task>, Diagnostic> {
        not_blank("source", &c.source)?;
        not_blank("destination", &c.destination)?;
        let matcher = compile_glob(c.pattern.as_deref(), "pattern")?;
        Ok(Box::new(MoveFilesRunner {
            source: c.source,
            destination: c.destination,
            matcher,
            recursive: c.include_subfolders,
            overwrite: c.overwrite,
            create_dest: c.create_destination_folder,
        }))
    }
}

/// Runnable [`MoveFiles`].
struct MoveFilesRunner {
    /// Source path or glob.
    source: String,
    /// Destination folder.
    destination: String,
    /// Optional compiled glob.
    matcher: Option<globset::GlobMatcher>,
    /// Recurse into subfolders.
    recursive: bool,
    /// Overwrite existing destination files.
    overwrite: bool,
    /// Create destination folder if missing.
    create_dest: bool,
}

impl Task for MoveFilesRunner {
    /// Moves every matched file into `destination`.
    fn run(&self, cx: TaskContext) -> TaskFuture {
        let source = self.source.clone();
        let destination = self.destination.clone();
        let matcher = self.matcher.clone();
        let recursive = self.recursive;
        let overwrite = self.overwrite;
        let create_dest = self.create_dest;
        Box::pin(async move {
            let src = resolve_local(&cx, &source, "source")?;
            let dst_dir = resolve_local(&cx, &destination, "destination")?;
            if create_dest {
                std::fs::create_dir_all(&dst_dir).map_err(|e| {
                    Diagnostic::error(format!("Could not create folder \"{destination}\"."))
                        .with_detail(e.to_string())
                })?;
            }
            let mut files = Vec::new();
            collect_files(&src, matcher.as_ref(), recursive, &mut files)?;
            for f in files {
                let name = f
                    .file_name()
                    .ok_or_else(|| Diagnostic::error("Source path has no file name."))?;
                move_one(&f, &dst_dir.join(name), overwrite)?;
            }
            Ok(handed_on(&cx))
        })
    }
}

/// `add_filenames_to_result`: appends matching file paths to `TaskResult.files`.
pub struct AddFilenamesToResult;

/// Config of [`AddFilenamesToResult`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct AddFilenamesToResultConfig {
    /// File paths, folders, or glob patterns to add.
    pub paths: Vec<String>,
    /// Optional filename glob filter.
    #[serde(default)]
    pub pattern: Option<String>,
    /// Recursively include files in subfolders (default `false`).
    #[serde(default)]
    pub include_subfolders: bool,
}

impl TaskSpec for AddFilenamesToResult {
    const TYPE: &'static str = "add_filenames_to_result";
    const CATEGORY: Category = Category::General;
    const ICON: &'static str = "list-plus";
    type Config = AddFilenamesToResultConfig;
    const DESCRIPTION: &'static str = "Adds matching file paths to the workflow result file list.";
    const EXAMPLE: &'static str =
        "- id: queue_files\n  type: add_filenames_to_result\n  paths: [\"in/*.csv\"]\n";

    /// Validates `paths` and optional `pattern`.
    fn build(c: Self::Config) -> Result<Box<dyn Task>, Diagnostic> {
        if c.paths.is_empty() {
            return Err(
                Diagnostic::error("\"paths\" needs at least one path or pattern.")
                    .at_path(KeyPath::root().key("paths")),
            );
        }
        for (i, p) in c.paths.iter().enumerate() {
            if p.trim().is_empty() {
                return Err(Diagnostic::error("Path entry can't be empty.")
                    .at_path(KeyPath::root().key("paths").index(i)));
            }
        }
        let matcher = compile_glob(c.pattern.as_deref(), "pattern")?;
        Ok(Box::new(AddFilenamesRunner {
            paths: c.paths,
            matcher,
            recursive: c.include_subfolders,
        }))
    }
}

/// Runnable [`AddFilenamesToResult`].
struct AddFilenamesRunner {
    /// Source paths/globs.
    paths: Vec<String>,
    /// Optional filename matcher.
    matcher: Option<globset::GlobMatcher>,
    /// Recurse into subfolders.
    recursive: bool,
}

impl Task for AddFilenamesRunner {
    /// Appends all matching files to the previous result's file list.
    fn run(&self, cx: TaskContext) -> TaskFuture {
        let paths = self.paths.clone();
        let matcher = self.matcher.clone();
        let recursive = self.recursive;
        Box::pin(async move {
            let mut out = handed_on(&cx);
            for raw in &paths {
                let p = resolve_local(&cx, raw, "paths")?;
                collect_files(&p, matcher.as_ref(), recursive, &mut out.files)?;
            }
            Ok(out)
        })
    }
}

/// Action applied by [`ProcessResultFilenames`] to each matching result file.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ResultFileAction {
    /// Copy each result file to `destination`.
    Copy,
    /// Move each result file to `destination`.
    Move,
    /// Delete each result file.
    Delete,
}

/// `process_result_filenames`: copies, moves, or deletes files in the previous task result.
pub struct ProcessResultFilenames;

/// Config of [`ProcessResultFilenames`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ProcessResultFilenamesConfig {
    /// Action to perform (`copy`, `move`, or `delete`).
    pub action: ResultFileAction,
    /// Destination folder (required for `copy` and `move`).
    #[serde(default)]
    pub destination: Option<String>,
    /// Optional filename glob filter applied to result filenames.
    #[serde(default)]
    pub pattern: Option<String>,
    /// Overwrite existing destination files (default `true`).
    #[serde(default = "yes")]
    pub overwrite: bool,
}

impl TaskSpec for ProcessResultFilenames {
    const TYPE: &'static str = "process_result_filenames";
    const CATEGORY: Category = Category::General;
    const ICON: &'static str = "list-checks";
    type Config = ProcessResultFilenamesConfig;
    const DESCRIPTION: &'static str =
        "Copies, moves, or deletes files carried in the previous task result.";
    const EXAMPLE: &'static str = "- id: archive_res\n  type: process_result_filenames\n  action: move\n  destination: done\n";

    /// Validates `action`, required `destination`, and optional `pattern`.
    fn build(c: Self::Config) -> Result<Box<dyn Task>, Diagnostic> {
        if matches!(c.action, ResultFileAction::Copy | ResultFileAction::Move) {
            match &c.destination {
                Some(d) if !d.trim().is_empty() => {}
                _ => {
                    return Err(Diagnostic::error(
                        "\"destination\" is required for copy and move actions.",
                    )
                    .at_path(KeyPath::root().key("destination")));
                }
            }
        }
        let matcher = compile_glob(c.pattern.as_deref(), "pattern")?;
        Ok(Box::new(ProcessResultRunner {
            action: c.action,
            destination: c.destination,
            matcher,
            overwrite: c.overwrite,
        }))
    }
}

/// Runnable [`ProcessResultFilenames`].
struct ProcessResultRunner {
    /// Action to apply.
    action: ResultFileAction,
    /// Optional destination folder.
    destination: Option<String>,
    /// Optional filename matcher.
    matcher: Option<globset::GlobMatcher>,
    /// Overwrite existing files.
    overwrite: bool,
}

impl Task for ProcessResultRunner {
    /// Processes each matching file from `cx.previous.files` and updates the result file list.
    fn run(&self, cx: TaskContext) -> TaskFuture {
        let action = self.action;
        let destination = self.destination.clone();
        let matcher = self.matcher.clone();
        let overwrite = self.overwrite;
        Box::pin(async move {
            let dst_dir = match &destination {
                Some(d) => {
                    let p = resolve_local(&cx, d, "destination")?;
                    std::fs::create_dir_all(&p).map_err(|e| {
                        Diagnostic::error(format!("Could not create folder \"{d}\"."))
                            .with_detail(e.to_string())
                    })?;
                    Some(p)
                }
                None => None,
            };

            let mut out = handed_on(&cx);
            let mut updated = Vec::with_capacity(out.files.len());
            for f in out.files {
                let matched = match &matcher {
                    None => true,
                    Some(m) => f
                        .file_name()
                        .and_then(|n| n.to_str())
                        .is_some_and(|n| m.is_match(n)),
                };
                if !matched {
                    updated.push(f);
                    continue;
                }
                match action {
                    ResultFileAction::Copy => {
                        let dir = dst_dir.as_ref().expect("checked");
                        let name = f
                            .file_name()
                            .ok_or_else(|| Diagnostic::error("Result file has no name."))?;
                        let target = dir.join(name);
                        if target.exists() && !overwrite {
                            return Err(Diagnostic::error(format!(
                                "Destination \"{}\" already exists.",
                                target.display()
                            )));
                        }
                        std::fs::copy(&f, &target).map_err(|e| {
                            Diagnostic::error(format!("Could not copy \"{}\".", f.display()))
                                .with_detail(e.to_string())
                        })?;
                        updated.push(target);
                    }
                    ResultFileAction::Move => {
                        let dir = dst_dir.as_ref().expect("checked");
                        let name = f
                            .file_name()
                            .ok_or_else(|| Diagnostic::error("Result file has no name."))?;
                        let target = dir.join(name);
                        move_one(&f, &target, overwrite)?;
                        updated.push(target);
                    }
                    ResultFileAction::Delete => {
                        if f.exists() {
                            std::fs::remove_file(&f).map_err(|e| {
                                Diagnostic::error(format!("Could not delete \"{}\".", f.display()))
                                    .with_detail(e.to_string())
                            })?;
                        }
                    }
                }
            }
            out.files = updated;
            Ok(out)
        })
    }
}

/// `wait_for_file`: polls until a local file appears or times out.
pub struct WaitForFile;

/// Config of [`WaitForFile`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct WaitForFileConfig {
    /// File path to wait for.
    pub file: String,
    /// Polling interval in milliseconds (default `500`).
    #[serde(default = "default_cycle_ms")]
    pub check_cycle_time_ms: u64,
    /// Maximum time to wait in milliseconds (default `60000`; `0` checks once).
    #[serde(default = "default_max_wait_ms")]
    pub max_timeout_ms: u64,
    /// Fail the task on timeout (default `true`); `false` succeeds even if still missing.
    #[serde(default = "yes")]
    pub fail_on_timeout: bool,
}

/// Default polling interval (500 ms).
fn default_cycle_ms() -> u64 {
    500
}

/// Default timeout (60 seconds).
fn default_max_wait_ms() -> u64 {
    60_000
}

impl TaskSpec for WaitForFile {
    const TYPE: &'static str = "wait_for_file";
    const CATEGORY: Category = Category::General;
    const ICON: &'static str = "clock";
    type Config = WaitForFileConfig;
    const DESCRIPTION: &'static str = "Polls until a file exists on disk or the timeout expires.";
    const EXAMPLE: &'static str =
        "- id: wait_ready\n  type: wait_for_file\n  file: in/ready.flag\n  max_timeout_ms: 30000\n";

    /// Validates `file` and `check_cycle_time_ms`.
    fn build(c: Self::Config) -> Result<Box<dyn Task>, Diagnostic> {
        not_blank("file", &c.file)?;
        if c.check_cycle_time_ms == 0 {
            return Err(
                Diagnostic::error("\"check_cycle_time_ms\" must be at least 1.")
                    .at_path(KeyPath::root().key("check_cycle_time_ms")),
            );
        }
        Ok(Box::new(WaitForFileRunner(c)))
    }
}

/// Runnable [`WaitForFile`].
struct WaitForFileRunner(WaitForFileConfig);

impl Task for WaitForFileRunner {
    /// Polls until `file` exists, the timeout elapses, or the run is cancelled.
    fn run(&self, cx: TaskContext) -> TaskFuture {
        let file = self.0.file.clone();
        let cycle = Duration::from_millis(self.0.check_cycle_time_ms);
        let max_wait = Duration::from_millis(self.0.max_timeout_ms);
        let fail_on_timeout = self.0.fail_on_timeout;
        Box::pin(async move {
            let p = resolve_local(&cx, &file, "file")?;
            let start = Instant::now();
            loop {
                if p.exists() {
                    return Ok(handed_on(&cx));
                }
                if start.elapsed() >= max_wait {
                    if fail_on_timeout {
                        return Err(Diagnostic::error(format!(
                            "Timed out waiting for file \"{file}\"."
                        )));
                    }
                    return Ok(handed_on(&cx));
                }
                let remain = max_wait.saturating_sub(start.elapsed());
                let sleep = cycle.min(remain);
                tokio::select! {
                    () = cx.cancel.cancelled() => {
                        return Err(Diagnostic::error("Cancelled while waiting for file."));
                    }
                    () = tokio::time::sleep(sleep) => {}
                }
            }
        })
    }
}
