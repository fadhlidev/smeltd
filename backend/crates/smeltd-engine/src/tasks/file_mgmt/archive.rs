//! ZIP archive workflow tasks: `zip_file` and `unzip_file`.

use std::io::{Read as _, Write as _};

use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};
use zip::write::SimpleFileOptions;
use zip::{CompressionMethod, ZipArchive, ZipWriter};

use super::{collect_files, compile_glob, move_one, resolve_local, yes};
use crate::nodes::postgres::not_blank;
use crate::registry::{Category, TaskSpec};
use crate::tasks::handed_on;
use crate::workflow::{Task, TaskContext, TaskFuture};

/// Post-zip action for [`ZipFileTask`].
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum TaskAfterZip {
    /// Leave source files untouched (default).
    #[default]
    Nothing,
    /// Delete source files after zipping.
    Delete,
    /// Move source files into `move_to_folder`.
    MoveTo,
}

/// `zip_file` task: compresses matching files into a `.zip` archive.
pub struct ZipFileTask;

/// Config of [`ZipFileTask`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ZipFileTaskConfig {
    /// Source file, folder, or glob pattern.
    pub source: String,
    /// Target `.zip` archive file path.
    pub target_file: String,
    /// Optional filename glob filter.
    #[serde(default)]
    pub pattern: Option<String>,
    /// Recursively include files in subfolders (default `false`).
    #[serde(default)]
    pub include_subfolders: bool,
    /// Deflate compression level, 0 (stored) to 9 (smallest), default `6`.
    #[serde(default = "default_level")]
    pub compression_level: i64,
    /// Overwrite existing target archive (default `true`).
    #[serde(default = "yes")]
    pub overwrite: bool,
    /// Action on source files after creating the archive (default `nothing`).
    #[serde(default)]
    pub after_zip: TaskAfterZip,
    /// Destination folder required when `after_zip` is `move_to`.
    #[serde(default)]
    pub move_to_folder: Option<String>,
}

/// Default compression level (6).
fn default_level() -> i64 {
    6
}

impl TaskSpec for ZipFileTask {
    const TYPE: &'static str = "zip_file";
    const CATEGORY: Category = Category::General;
    const ICON: &'static str = "archive";
    type Config = ZipFileTaskConfig;
    const DESCRIPTION: &'static str =
        "Creates a standard ZIP archive from files matching a path or pattern.";
    const EXAMPLE: &'static str =
        "- id: pack\n  type: zip_file\n  source: out/*.csv\n  target_file: out/bundle.zip\n";

    /// Validates `source`, `target_file`, compression level, and `after_zip`.
    fn build(c: Self::Config) -> Result<Box<dyn Task>, Diagnostic> {
        not_blank("source", &c.source)?;
        not_blank("target_file", &c.target_file)?;
        if !(0..=9).contains(&c.compression_level) {
            return Err(
                Diagnostic::error("\"compression_level\" must be between 0 and 9.")
                    .at_path(KeyPath::root().key("compression_level")),
            );
        }
        if c.after_zip == TaskAfterZip::MoveTo {
            match &c.move_to_folder {
                Some(f) if !f.trim().is_empty() => {}
                _ => {
                    return Err(Diagnostic::error(
                        "\"move_to_folder\" is required when \"after_zip\" is \"move_to\".",
                    )
                    .at_path(KeyPath::root().key("move_to_folder")));
                }
            }
        }
        let matcher = compile_glob(c.pattern.as_deref(), "pattern")?;
        Ok(Box::new(ZipRunner {
            source: c.source,
            target_file: c.target_file,
            matcher,
            recursive: c.include_subfolders,
            level: c.compression_level,
            overwrite: c.overwrite,
            after_zip: c.after_zip,
            move_to_folder: c.move_to_folder,
        }))
    }
}

/// Runnable [`ZipFileTask`].
struct ZipRunner {
    /// Source path or glob.
    source: String,
    /// Target `.zip` path.
    target_file: String,
    /// Optional filename matcher.
    matcher: Option<globset::GlobMatcher>,
    /// Recurse into subfolders.
    recursive: bool,
    /// Compression level 0..=9.
    level: i64,
    /// Overwrite existing archive.
    overwrite: bool,
    /// Post-zip action.
    after_zip: TaskAfterZip,
    /// Move destination when `after_zip == MoveTo`.
    move_to_folder: Option<String>,
}

impl Task for ZipRunner {
    /// Writes matched files into the target `.zip` archive and applies `after_zip`.
    fn run(&self, cx: TaskContext) -> TaskFuture {
        let source = self.source.clone();
        let target_file = self.target_file.clone();
        let matcher = self.matcher.clone();
        let recursive = self.recursive;
        let level = self.level;
        let overwrite = self.overwrite;
        let after_zip = self.after_zip;
        let move_to = self.move_to_folder.clone();

        Box::pin(async move {
            let src = resolve_local(&cx, &source, "source")?;
            let tgt = resolve_local(&cx, &target_file, "target_file")?;
            if tgt.exists() && !overwrite {
                return Err(Diagnostic::error(format!(
                    "Archive \"{target_file}\" already exists and \"overwrite\" is false."
                )));
            }
            if let Some(parent) = tgt.parent() {
                std::fs::create_dir_all(parent).map_err(|e| {
                    Diagnostic::error(format!("Could not create folder for \"{target_file}\"."))
                        .with_detail(e.to_string())
                })?;
            }

            let mut files = Vec::new();
            collect_files(&src, matcher.as_ref(), recursive, &mut files)?;

            let method = if level == 0 {
                CompressionMethod::Stored
            } else {
                CompressionMethod::Deflated
            };
            let opts = SimpleFileOptions::default()
                .compression_method(method)
                .compression_level(Some(level));

            let out_f = std::fs::File::create(&tgt).map_err(|e| {
                Diagnostic::error(format!("Could not create \"{target_file}\"."))
                    .with_detail(e.to_string())
            })?;
            let mut zw = ZipWriter::new(out_f);
            let base_dir = if src.is_dir() {
                Some(src.as_path())
            } else {
                src.parent()
            };
            for f in &files {
                let entry_name = base_dir
                    .and_then(|b| f.strip_prefix(b).ok())
                    .or_else(|| f.file_name().map(std::path::Path::new))
                    .map(|p| p.to_string_lossy().replace('\\', "/"))
                    .unwrap_or_else(|| f.to_string_lossy().into_owned());
                let bytes = std::fs::read(f).map_err(|e| {
                    Diagnostic::error(format!("Could not read \"{}\".", f.display()))
                        .with_detail(e.to_string())
                })?;
                zw.start_file(&entry_name, opts).map_err(|e| {
                    Diagnostic::error(format!("Could not add \"{entry_name}\" to archive."))
                        .with_detail(e.to_string())
                })?;
                zw.write_all(&bytes).map_err(|e| {
                    Diagnostic::error(format!("Could not write \"{entry_name}\" to archive."))
                        .with_detail(e.to_string())
                })?;
            }
            zw.finish().map_err(|e| {
                Diagnostic::error(format!("Could not finalize \"{target_file}\"."))
                    .with_detail(e.to_string())
            })?;

            match after_zip {
                TaskAfterZip::Nothing => {}
                TaskAfterZip::Delete => {
                    for f in &files {
                        std::fs::remove_file(f).map_err(|e| {
                            Diagnostic::error(format!("Could not delete \"{}\".", f.display()))
                                .with_detail(e.to_string())
                        })?;
                    }
                }
                TaskAfterZip::MoveTo => {
                    let folder = move_to.as_deref().expect("checked");
                    let dest = resolve_local(&cx, folder, "move_to_folder")?;
                    std::fs::create_dir_all(&dest).map_err(|e| {
                        Diagnostic::error(format!("Could not create \"{folder}\"."))
                            .with_detail(e.to_string())
                    })?;
                    for f in &files {
                        let name = f
                            .file_name()
                            .ok_or_else(|| Diagnostic::error("Source path has no file name."))?;
                        move_one(f, &dest.join(name), true)?;
                    }
                }
            }
            Ok(handed_on(&cx))
        })
    }
}

/// `unzip_file`: extracts entries from a `.zip` archive into a target folder.
pub struct UnzipFile;

/// Config of [`UnzipFile`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct UnzipFileConfig {
    /// Source `.zip` archive path.
    pub source_file: String,
    /// Target folder to extract into.
    pub target_folder: String,
    /// Optional filename glob filter applied to archive entries.
    #[serde(default)]
    pub pattern: Option<String>,
    /// Overwrite existing extracted files (default `true`).
    #[serde(default = "yes")]
    pub overwrite: bool,
    /// Append extracted file paths to result files (default `false`).
    #[serde(default)]
    pub add_result_filenames: bool,
}

impl TaskSpec for UnzipFile {
    const TYPE: &'static str = "unzip_file";
    const CATEGORY: Category = Category::General;
    const ICON: &'static str = "folder-open";
    type Config = UnzipFileConfig;
    const DESCRIPTION: &'static str = "Extracts files from a ZIP archive into a target folder.";
    const EXAMPLE: &'static str =
        "- id: unpack\n  type: unzip_file\n  source_file: in/bundle.zip\n  target_folder: work\n";

    /// Validates `source_file`, `target_folder`, and optional `pattern`.
    fn build(c: Self::Config) -> Result<Box<dyn Task>, Diagnostic> {
        not_blank("source_file", &c.source_file)?;
        not_blank("target_folder", &c.target_folder)?;
        let matcher = compile_glob(c.pattern.as_deref(), "pattern")?;
        Ok(Box::new(UnzipRunner {
            source_file: c.source_file,
            target_folder: c.target_folder,
            matcher,
            overwrite: c.overwrite,
            add_result: c.add_result_filenames,
        }))
    }
}

/// Runnable [`UnzipFile`].
struct UnzipRunner {
    /// Source `.zip` archive.
    source_file: String,
    /// Extraction target folder.
    target_folder: String,
    /// Optional entry filename glob.
    matcher: Option<globset::GlobMatcher>,
    /// Overwrite existing files.
    overwrite: bool,
    /// Append extracted paths to result files.
    add_result: bool,
}

impl Task for UnzipRunner {
    /// Extracts matching entries safely (blocking zip-slip via `enclosed_name`).
    fn run(&self, cx: TaskContext) -> TaskFuture {
        let source_file = self.source_file.clone();
        let target_folder = self.target_folder.clone();
        let matcher = self.matcher.clone();
        let overwrite = self.overwrite;
        let add_result = self.add_result;

        Box::pin(async move {
            let src = resolve_local(&cx, &source_file, "source_file")?;
            let dst = resolve_local(&cx, &target_folder, "target_folder")?;
            std::fs::create_dir_all(&dst).map_err(|e| {
                Diagnostic::error(format!("Could not create folder \"{target_folder}\"."))
                    .with_detail(e.to_string())
            })?;
            let file = std::fs::File::open(&src).map_err(|e| {
                Diagnostic::error(format!("Could not open archive \"{source_file}\"."))
                    .with_detail(e.to_string())
            })?;
            let mut archive = ZipArchive::new(file).map_err(|e| {
                Diagnostic::error(format!("\"{source_file}\" is not a valid ZIP archive."))
                    .with_detail(e.to_string())
            })?;

            let mut out = handed_on(&cx);
            for i in 0..archive.len() {
                let mut entry = archive.by_index(i).map_err(|e| {
                    Diagnostic::error(format!("Could not read entry {i} of \"{source_file}\"."))
                        .with_detail(e.to_string())
                })?;
                let Some(rel) = entry.enclosed_name() else {
                    return Err(Diagnostic::error(format!(
                        "Archive \"{source_file}\" contains an unsafe path \"{}\".",
                        entry.name().unwrap_or_default()
                    )));
                };
                if entry.is_dir() {
                    continue;
                }
                if let Some(ref m) = matcher {
                    let fname = rel.file_name().and_then(|n| n.to_str()).unwrap_or("");
                    if !m.is_match(fname) {
                        continue;
                    }
                }
                let out_path = dst.join(&rel);
                if out_path.exists() && !overwrite {
                    return Err(Diagnostic::error(format!(
                        "Target file \"{}\" already exists and \"overwrite\" is false.",
                        out_path.display()
                    )));
                }
                if let Some(parent) = out_path.parent() {
                    std::fs::create_dir_all(parent).map_err(|e| {
                        Diagnostic::error(format!(
                            "Could not create folder \"{}\".",
                            parent.display()
                        ))
                        .with_detail(e.to_string())
                    })?;
                }
                let mut buf = Vec::new();
                entry.read_to_end(&mut buf).map_err(|e| {
                    Diagnostic::error(format!("Could not read entry \"{}\".", rel.display()))
                        .with_detail(e.to_string())
                })?;
                std::fs::write(&out_path, &buf).map_err(|e| {
                    Diagnostic::error(format!("Could not write \"{}\".", out_path.display()))
                        .with_detail(e.to_string())
                })?;
                if add_result {
                    out.files.push(out_path);
                }
            }
            Ok(out)
        })
    }
}
