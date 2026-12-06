//! Basic file and folder tasks: `create_a_folder`, `create_file`,
//! `delete_file`, `delete_files`, `delete_folders`, `write_to_file`.

use std::io::Write as _;

use encoding_rs::Encoding;
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use super::{collect_files, compile_glob, resolve_local, yes};
use crate::nodes::postgres::not_blank;
use crate::registry::{Category, TaskSpec};
use crate::tasks::handed_on;
use crate::workflow::{Task, TaskContext, TaskFuture};

/// `create_a_folder`: creates a local folder.
pub struct CreateFolder;

/// Config of [`CreateFolder`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct CreateFolderConfig {
    /// Folder path to create.
    pub folder: String,
    /// Create missing parent directories (default `true`).
    #[serde(default = "yes")]
    pub create_parents: bool,
    /// Fail if the folder already exists (default `false`).
    #[serde(default)]
    pub fail_if_exists: bool,
}

impl TaskSpec for CreateFolder {
    const TYPE: &'static str = "create_a_folder";
    const CATEGORY: Category = Category::General;
    const ICON: &'static str = "folder-plus";
    type Config = CreateFolderConfig;
    const DESCRIPTION: &'static str = "Creates a folder on disk.";
    const EXAMPLE: &'static str = "- id: mk_out\n  type: create_a_folder\n  folder: out/daily\n";

    /// Validates `folder`.
    fn build(c: Self::Config) -> Result<Box<dyn Task>, Diagnostic> {
        not_blank("folder", &c.folder)?;
        Ok(Box::new(CreateFolderRunner(c)))
    }
}

/// Runnable [`CreateFolder`].
struct CreateFolderRunner(CreateFolderConfig);

impl Task for CreateFolderRunner {
    /// Creates the folder and hands the previous result on.
    fn run(&self, cx: TaskContext) -> TaskFuture {
        let folder = self.0.folder.clone();
        let parents = self.0.create_parents;
        let fail_exists = self.0.fail_if_exists;
        Box::pin(async move {
            let p = resolve_local(&cx, &folder, "folder")?;
            if p.exists() {
                if fail_exists {
                    return Err(Diagnostic::error(format!(
                        "Folder \"{folder}\" already exists."
                    )));
                }
                return Ok(handed_on(&cx));
            }
            let res = if parents {
                std::fs::create_dir_all(&p)
            } else {
                std::fs::create_dir(&p)
            };
            res.map_err(|e| {
                Diagnostic::error(format!("Could not create folder \"{folder}\"."))
                    .with_detail(e.to_string())
            })?;
            Ok(handed_on(&cx))
        })
    }
}

/// `create_file`: creates an empty file on disk.
pub struct CreateFile;

/// Config of [`CreateFile`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct CreateFileConfig {
    /// File path to create.
    pub file: String,
    /// Fail if the file already exists (default `false`).
    #[serde(default)]
    pub fail_if_exists: bool,
    /// Add the created file path to the workflow's result files (default `false`).
    #[serde(default)]
    pub add_filename_to_result: bool,
}

impl TaskSpec for CreateFile {
    const TYPE: &'static str = "create_file";
    const CATEGORY: Category = Category::General;
    const ICON: &'static str = "file-plus";
    type Config = CreateFileConfig;
    const DESCRIPTION: &'static str = "Creates an empty file on disk.";
    const EXAMPLE: &'static str = "- id: touch_flag\n  type: create_file\n  file: out/ready.flag\n";

    /// Validates `file`.
    fn build(c: Self::Config) -> Result<Box<dyn Task>, Diagnostic> {
        not_blank("file", &c.file)?;
        Ok(Box::new(CreateFileRunner(c)))
    }
}

/// Runnable [`CreateFile`].
struct CreateFileRunner(CreateFileConfig);

impl Task for CreateFileRunner {
    /// Creates the empty file and optionally appends it to result files.
    fn run(&self, cx: TaskContext) -> TaskFuture {
        let file = self.0.file.clone();
        let fail_exists = self.0.fail_if_exists;
        let add = self.0.add_filename_to_result;
        Box::pin(async move {
            let p = resolve_local(&cx, &file, "file")?;
            if p.exists() && fail_exists {
                return Err(Diagnostic::error(format!(
                    "File \"{file}\" already exists."
                )));
            }
            if let Some(parent) = p.parent() {
                std::fs::create_dir_all(parent).map_err(|e| {
                    Diagnostic::error(format!("Could not create folder for \"{file}\"."))
                        .with_detail(e.to_string())
                })?;
            }
            std::fs::File::create(&p).map_err(|e| {
                Diagnostic::error(format!("Could not create file \"{file}\"."))
                    .with_detail(e.to_string())
            })?;
            let mut out = handed_on(&cx);
            if add {
                out.files.push(p);
            }
            Ok(out)
        })
    }
}

/// `delete_file`: deletes a single local file.
pub struct DeleteFile;

/// Config of [`DeleteFile`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct DeleteFileConfig {
    /// File path to delete.
    pub file: String,
    /// Fail if the file does not exist (default `false`).
    #[serde(default)]
    pub fail_if_not_exists: bool,
}

impl TaskSpec for DeleteFile {
    const TYPE: &'static str = "delete_file";
    const CATEGORY: Category = Category::General;
    const ICON: &'static str = "file-minus";
    type Config = DeleteFileConfig;
    const DESCRIPTION: &'static str = "Deletes a single file on disk.";
    const EXAMPLE: &'static str = "- id: rm_flag\n  type: delete_file\n  file: out/ready.flag\n";

    /// Validates `file`.
    fn build(c: Self::Config) -> Result<Box<dyn Task>, Diagnostic> {
        not_blank("file", &c.file)?;
        Ok(Box::new(DeleteFileRunner(c)))
    }
}

/// Runnable [`DeleteFile`].
struct DeleteFileRunner(DeleteFileConfig);

impl Task for DeleteFileRunner {
    /// Deletes the file if present.
    fn run(&self, cx: TaskContext) -> TaskFuture {
        let file = self.0.file.clone();
        let fail_missing = self.0.fail_if_not_exists;
        Box::pin(async move {
            let p = resolve_local(&cx, &file, "file")?;
            if !p.exists() {
                if fail_missing {
                    return Err(Diagnostic::error(format!("File \"{file}\" was not found.")));
                }
                return Ok(handed_on(&cx));
            }
            std::fs::remove_file(&p).map_err(|e| {
                Diagnostic::error(format!("Could not delete file \"{file}\"."))
                    .with_detail(e.to_string())
            })?;
            Ok(handed_on(&cx))
        })
    }
}

/// `delete_files`: deletes all files matching paths/patterns.
pub struct DeleteFiles;

/// Config of [`DeleteFiles`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct DeleteFilesConfig {
    /// File paths, folders, or glob patterns to delete.
    pub paths: Vec<String>,
    /// Optional filename glob filter applied to folder entries.
    #[serde(default)]
    pub pattern: Option<String>,
    /// Recursively delete matching files in subfolders (default `false`).
    #[serde(default)]
    pub include_subfolders: bool,
}

impl TaskSpec for DeleteFiles {
    const TYPE: &'static str = "delete_files";
    const CATEGORY: Category = Category::General;
    const ICON: &'static str = "trash-2";
    type Config = DeleteFilesConfig;
    const DESCRIPTION: &'static str = "Deletes files matching one or more paths or glob patterns.";
    const EXAMPLE: &'static str =
        "- id: clean_tmp\n  type: delete_files\n  paths: [\"tmp/*.csv\"]\n";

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
        Ok(Box::new(DeleteFilesRunner {
            paths: c.paths,
            matcher,
            recursive: c.include_subfolders,
        }))
    }
}

/// Runnable [`DeleteFiles`].
struct DeleteFilesRunner {
    /// Target paths/globs.
    paths: Vec<String>,
    /// Optional compiled filename glob.
    matcher: Option<globset::GlobMatcher>,
    /// Recurse into subfolders.
    recursive: bool,
}

impl Task for DeleteFilesRunner {
    /// Collects and deletes every matching file.
    fn run(&self, cx: TaskContext) -> TaskFuture {
        let paths = self.paths.clone();
        let matcher = self.matcher.clone();
        let recursive = self.recursive;
        Box::pin(async move {
            let mut files = Vec::new();
            for raw in &paths {
                let p = resolve_local(&cx, raw, "paths")?;
                collect_files(&p, matcher.as_ref(), recursive, &mut files)?;
            }
            for f in files {
                std::fs::remove_file(&f).map_err(|e| {
                    Diagnostic::error(format!("Could not delete \"{}\".", f.display()))
                        .with_detail(e.to_string())
                })?;
            }
            Ok(handed_on(&cx))
        })
    }
}

/// `delete_folders`: recursively deletes one or more local folders.
pub struct DeleteFolders;

/// Config of [`DeleteFolders`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct DeleteFoldersConfig {
    /// Folder paths to delete (including all contents).
    pub folders: Vec<String>,
    /// Fail if a folder does not exist (default `false`).
    #[serde(default)]
    pub fail_if_not_exists: bool,
}

impl TaskSpec for DeleteFolders {
    const TYPE: &'static str = "delete_folders";
    const CATEGORY: Category = Category::General;
    const ICON: &'static str = "folder-x";
    type Config = DeleteFoldersConfig;
    const DESCRIPTION: &'static str = "Recursively deletes one or more folders and their contents.";
    const EXAMPLE: &'static str = "- id: rm_work\n  type: delete_folders\n  folders: [tmp/run]\n";

    /// Validates `folders`.
    fn build(c: Self::Config) -> Result<Box<dyn Task>, Diagnostic> {
        if c.folders.is_empty() {
            return Err(Diagnostic::error("\"folders\" needs at least one folder.")
                .at_path(KeyPath::root().key("folders")));
        }
        for (i, f) in c.folders.iter().enumerate() {
            if f.trim().is_empty() {
                return Err(Diagnostic::error("Folder entry can't be empty.")
                    .at_path(KeyPath::root().key("folders").index(i)));
            }
        }
        Ok(Box::new(DeleteFoldersRunner(c)))
    }
}

/// Runnable [`DeleteFolders`].
struct DeleteFoldersRunner(DeleteFoldersConfig);

impl Task for DeleteFoldersRunner {
    /// Deletes each configured folder recursively.
    fn run(&self, cx: TaskContext) -> TaskFuture {
        let folders = self.0.folders.clone();
        let fail_missing = self.0.fail_if_not_exists;
        Box::pin(async move {
            for f in &folders {
                let p = resolve_local(&cx, f, "folders")?;
                if !p.exists() {
                    if fail_missing {
                        return Err(Diagnostic::error(format!("Folder \"{f}\" was not found.")));
                    }
                    continue;
                }
                std::fs::remove_dir_all(&p).map_err(|e| {
                    Diagnostic::error(format!("Could not delete folder \"{f}\"."))
                        .with_detail(e.to_string())
                })?;
            }
            Ok(handed_on(&cx))
        })
    }
}

/// `write_to_file`: writes text content to a local file.
pub struct WriteToFile;

/// Config of [`WriteToFile`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct WriteToFileConfig {
    /// Target file path.
    pub file: String,
    /// Text content to write.
    pub content: String,
    /// Append to existing file instead of overwriting (default `false`).
    #[serde(default)]
    pub append: bool,
    /// Character encoding (default `"UTF-8"`).
    #[serde(default = "default_utf8")]
    pub encoding: String,
    /// Create missing parent directories (default `true`).
    #[serde(default = "yes")]
    pub create_parent_folder: bool,
}

/// Default encoding `"UTF-8"`.
fn default_utf8() -> String {
    "UTF-8".to_owned()
}

impl TaskSpec for WriteToFile {
    const TYPE: &'static str = "write_to_file";
    const CATEGORY: Category = Category::General;
    const ICON: &'static str = "file-pen";
    type Config = WriteToFileConfig;
    const DESCRIPTION: &'static str = "Writes text content to a file.";
    const EXAMPLE: &'static str =
        "- id: write_marker\n  type: write_to_file\n  file: out/status.txt\n  content: ok\n";

    /// Validates `file` and `encoding`.
    fn build(c: Self::Config) -> Result<Box<dyn Task>, Diagnostic> {
        not_blank("file", &c.file)?;
        let enc = Encoding::for_label(c.encoding.trim().as_bytes()).ok_or_else(|| {
            Diagnostic::error(format!("Unknown character encoding \"{}\".", c.encoding))
                .at_path(KeyPath::root().key("encoding"))
        })?;
        Ok(Box::new(WriteToFileRunner {
            file: c.file,
            content: c.content,
            append: c.append,
            encoding: enc,
            create_parent: c.create_parent_folder,
        }))
    }
}

/// Runnable [`WriteToFile`].
struct WriteToFileRunner {
    /// Target file path.
    file: String,
    /// Text content.
    content: String,
    /// Append instead of truncating.
    append: bool,
    /// Resolved character encoding.
    encoding: &'static Encoding,
    /// Create missing parent folders.
    create_parent: bool,
}

impl Task for WriteToFileRunner {
    /// Encodes `content` and writes it to `file`.
    fn run(&self, cx: TaskContext) -> TaskFuture {
        let file = self.file.clone();
        let content = self.content.clone();
        let append = self.append;
        let encoding = self.encoding;
        let create_parent = self.create_parent;
        Box::pin(async move {
            let p = resolve_local(&cx, &file, "file")?;
            if create_parent && let Some(parent) = p.parent() {
                std::fs::create_dir_all(parent).map_err(|e| {
                    Diagnostic::error(format!("Could not create folder for \"{file}\"."))
                        .with_detail(e.to_string())
                })?;
            }
            let (encoded, _, _) = encoding.encode(&content);
            let mut f = std::fs::OpenOptions::new()
                .create(true)
                .write(true)
                .append(append)
                .truncate(!append)
                .open(&p)
                .map_err(|e| {
                    Diagnostic::error(format!("Could not open \"{file}\" for writing."))
                        .with_detail(e.to_string())
                })?;
            f.write_all(&encoded).map_err(|e| {
                Diagnostic::error(format!("Could not write to \"{file}\"."))
                    .with_detail(e.to_string())
            })?;
            Ok(handed_on(&cx))
        })
    }
}
