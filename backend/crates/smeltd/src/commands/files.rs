//! Turns the paths given to `validate`/`fmt` into definition files: files
//! are kept as given, folders are searched (subfolders too) for
//! `*.pipeline.yaml` and `*.workflow.yaml`.
//!
//! Uses the `ignore` crate's walker (maintained; `walkdir` has had no
//! release in over a year) with its ignore-file filters switched off.

use std::path::{Path, PathBuf};

use anyhow::Context;

/// File name endings of definition files.
const SUFFIXES: [&str; 4] = [
    ".pipeline.yaml",
    ".pipeline.yml",
    ".workflow.yaml",
    ".workflow.yml",
];

/// Every definition file named by `paths`, in the order given; files found
/// in a folder are sorted by path. Hidden folders and `node_modules` /
/// `target` are skipped. A path that doesn't exist is kept so the command
/// reports it like any unreadable file.
///
/// # Errors
/// A folder that can't be read, or that holds no definition file.
pub(super) fn expand(paths: &[PathBuf]) -> anyhow::Result<Vec<PathBuf>> {
    let mut files = Vec::new();
    for path in paths {
        if path.is_dir() {
            let before = files.len();
            walk(path, &mut files)?;
            anyhow::ensure!(
                files.len() > before,
                "No *.pipeline.yaml or *.workflow.yaml files in {}.",
                path.display()
            );
        } else {
            files.push(path.clone());
        }
    }
    Ok(files)
}

/// Adds the definition files under `dir` to `files`, sorted. Ignore files
/// (`.gitignore` and the like) are not read: what gets checked depends only
/// on the folder's content.
fn walk(dir: &Path, files: &mut Vec<PathBuf>) -> anyhow::Result<()> {
    let entries = ignore::WalkBuilder::new(dir)
        .standard_filters(false)
        .sort_by_file_name(std::cmp::Ord::cmp)
        .filter_entry(|e| e.depth() == 0 || !skipped(e.file_name().to_str().unwrap_or("")))
        .build();
    for entry in entries {
        let entry = entry.with_context(|| format!("Can't read {}", dir.display()))?;
        let name = entry.file_name().to_str().unwrap_or("");
        let is_file = entry.file_type().is_some_and(|t| t.is_file());
        if is_file && SUFFIXES.iter().any(|s| name.ends_with(s)) {
            files.push(entry.into_path());
        }
    }
    Ok(())
}

/// Folders never searched: hidden ones and build/dependency output.
fn skipped(name: &str) -> bool {
    name.starts_with('.') || name == "node_modules" || name == "target"
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Fresh folder tree for one test: `files` are created empty.
    fn tree(tag: &str, files: &[&str]) -> PathBuf {
        let dir =
            std::env::temp_dir().join(format!("smeltd-cli-files-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        for f in files {
            let p = dir.join(f);
            std::fs::create_dir_all(p.parent().expect("parent")).expect("mkdir");
            std::fs::write(p, "").expect("write");
        }
        dir
    }

    /// Folders are searched recursively and sorted; other files, hidden
    /// and build folders are left out, `.gitignore` is not obeyed; files
    /// and missing paths stay as given.
    #[test]
    fn expands_folders() {
        let dir = tree(
            "walk",
            &[
                "b/x.workflow.yaml",
                "a.pipeline.yaml",
                "notes.yaml",
                "c.pipeline.yml",
                ".git/h.pipeline.yaml",
                "target/t.pipeline.yaml",
                "node_modules/n.pipeline.yaml",
                ".gitignore",
                "d/.gitignore",
                "d/kept.pipeline.yaml",
            ],
        );
        std::fs::write(dir.join(".gitignore"), "a.pipeline.yaml\n").expect("ignore file");
        std::fs::write(dir.join("d/.gitignore"), "*\n").expect("ignore file");
        let rel = |p: &PathBuf| {
            p.strip_prefix(&dir)
                .map(Path::to_path_buf)
                .unwrap_or(p.clone())
        };
        let got: Vec<_> = expand(&[dir.clone(), "gone.yaml".into()])
            .expect("expand")
            .iter()
            .map(rel)
            .collect();
        assert_eq!(
            got,
            [
                PathBuf::from("a.pipeline.yaml"),
                "b/x.workflow.yaml".into(),
                "c.pipeline.yml".into(),
                "d/kept.pipeline.yaml".into(),
                "gone.yaml".into()
            ]
        );
    }

    /// A folder without definition files is an error naming it.
    #[test]
    fn empty_folder_is_an_error() {
        let dir = tree("empty", &["readme.md"]);
        let msg = expand(std::slice::from_ref(&dir))
            .expect_err("empty")
            .to_string();
        assert!(msg.starts_with("No *.pipeline.yaml"), "{msg}");
        assert!(msg.contains(&dir.display().to_string()), "{msg}");
    }

    /// A hidden folder given by name is still searched.
    #[test]
    fn named_hidden_folder_is_searched() {
        let dir = tree("hidden", &[".flows/a.pipeline.yaml"]);
        let got = expand(&[dir.join(".flows")]).expect("expand");
        assert_eq!(got.len(), 1);
    }
}
