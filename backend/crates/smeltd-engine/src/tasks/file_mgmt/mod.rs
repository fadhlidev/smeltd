//! File management workflow tasks (`create_a_folder`, `create_file`,
//! `delete_file`, `delete_files`, `delete_folders`, `write_to_file`,
//! `copy_files`, `move_files`, `add_filenames_to_result`,
//! `process_result_filenames`, `wait_for_file`, `zip_file`, `unzip_file`).

mod archive;
mod basic;
#[cfg(test)]
mod tests;
mod transfer;

use std::path::{Path, PathBuf};

use globset::{GlobBuilder, GlobMatcher};
use smeltd_core::{Diagnostic, KeyPath};

use crate::vfs::Place;
use crate::workflow::TaskContext;

pub use archive::{UnzipFile, UnzipFileConfig, ZipFileTask, ZipFileTaskConfig};
pub use basic::{
    CreateFile, CreateFileConfig, CreateFolder, CreateFolderConfig, DeleteFile, DeleteFileConfig,
    DeleteFiles, DeleteFilesConfig, DeleteFolders, DeleteFoldersConfig, WriteToFile,
    WriteToFileConfig,
};
pub use transfer::{
    AddFilenamesToResult, AddFilenamesToResultConfig, CopyFiles, CopyFilesConfig, MoveFiles,
    MoveFilesConfig, ProcessResultFilenames, ProcessResultFilenamesConfig, WaitForFile,
    WaitForFileConfig,
};

/// Default `true` for serde fields.
pub(super) fn yes() -> bool {
    true
}

/// Resolves a local path relative to the workflow's folder, rejecting remote URLs.
pub(super) fn resolve_local(cx: &TaskContext, raw: &str, key: &str) -> Result<PathBuf, Diagnostic> {
    match cx.vars.place(raw, None)? {
        Place::Local(p) => Ok(p),
        _ => Err(
            Diagnostic::error(format!("\"{key}\" must be a local file or folder path."))
                .at_path(KeyPath::root().key(key)),
        ),
    }
}

/// Compiles an optional filename glob pattern.
pub(super) fn compile_glob(
    pattern: Option<&str>,
    key: &str,
) -> Result<Option<GlobMatcher>, Diagnostic> {
    pattern
        .map(|p| {
            GlobBuilder::new(p)
                .literal_separator(true)
                .build()
                .map(|g| g.compile_matcher())
                .map_err(|e| {
                    Diagnostic::error(format!("\"{p}\" isn't a valid glob pattern."))
                        .with_detail(e.to_string())
                        .at_path(KeyPath::root().key(key))
                })
        })
        .transpose()
}

/// Collects matching local files from a single path (file, folder, or filename glob).
pub(super) fn collect_files(
    path: &Path,
    matcher: Option<&GlobMatcher>,
    recursive: bool,
    out: &mut Vec<PathBuf>,
) -> Result<(), Diagnostic> {
    let fname = path.file_name().and_then(|n| n.to_str()).unwrap_or("");
    let is_glob = fname.contains(['*', '?', '[', '{']);
    if is_glob {
        let parent = path.parent().unwrap_or_else(|| Path::new("."));
        if !parent.exists() {
            return Ok(());
        }
        let m = GlobBuilder::new(fname)
            .literal_separator(true)
            .build()
            .map_err(|e| {
                Diagnostic::error(format!("Invalid glob pattern \"{fname}\"."))
                    .with_detail(e.to_string())
            })?
            .compile_matcher();
        walk_files(parent, Some(&m), recursive, out)
    } else if !path.exists() {
        Ok(())
    } else if path.is_file() {
        let matched = match matcher {
            None => true,
            Some(m) => path
                .file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| m.is_match(n)),
        };
        if matched {
            out.push(path.to_path_buf());
        }
        Ok(())
    } else if path.is_dir() {
        walk_files(path, matcher, recursive, out)
    } else {
        Ok(())
    }
}

/// Recursively (when `recursive`) walks `dir`, appending matching files in sorted order.
fn walk_files(
    dir: &Path,
    matcher: Option<&GlobMatcher>,
    recursive: bool,
    out: &mut Vec<PathBuf>,
) -> Result<(), Diagnostic> {
    let mut entries: Vec<PathBuf> = std::fs::read_dir(dir)
        .map_err(|e| {
            Diagnostic::error(format!("Could not read folder \"{}\".", dir.display()))
                .with_detail(e.to_string())
        })?
        .map(|r| {
            r.map(|e| e.path()).map_err(|e| {
                Diagnostic::error(format!("Could not read entry in \"{}\".", dir.display()))
                    .with_detail(e.to_string())
            })
        })
        .collect::<Result<_, _>>()?;
    entries.sort();
    for p in entries {
        if p.is_dir() {
            if recursive {
                walk_files(&p, matcher, recursive, out)?;
            }
        } else if p.is_file() {
            let matched = match matcher {
                None => true,
                Some(m) => p
                    .file_name()
                    .and_then(|n| n.to_str())
                    .is_some_and(|n| m.is_match(n)),
            };
            if matched {
                out.push(p);
            }
        }
    }
    Ok(())
}

/// Moves `src` to `dst`, falling back to copy + remove across filesystems.
pub(super) fn move_one(src: &Path, dst: &Path, overwrite: bool) -> Result<(), Diagnostic> {
    if dst.exists() && !overwrite {
        return Err(Diagnostic::error(format!(
            "Destination \"{}\" already exists and \"overwrite\" is false.",
            dst.display()
        )));
    }
    if let Some(parent) = dst.parent() {
        std::fs::create_dir_all(parent).map_err(|e| {
            Diagnostic::error(format!("Could not create folder \"{}\".", parent.display()))
                .with_detail(e.to_string())
        })?;
    }
    if std::fs::rename(src, dst).is_err() {
        std::fs::copy(src, dst).map_err(|e| {
            Diagnostic::error(format!(
                "Could not copy \"{}\" to \"{}\".",
                src.display(),
                dst.display()
            ))
            .with_detail(e.to_string())
        })?;
        std::fs::remove_file(src).map_err(|e| {
            Diagnostic::error(format!(
                "Could not remove \"{}\" after copy.",
                src.display()
            ))
            .with_detail(e.to_string())
        })?;
    }
    Ok(())
}
