//! `get_file_names`: lists files or folders matching path/glob/regex rules
//! and emits one record per match with file metadata.
//!
//! ```yaml
//! - id: list_csvs
//!   type: get_file_names
//!   paths:
//!     - { path: data/in, include: ".*\\.csv$", recursive: true }
//!   filter: files
//!   row_number_field: row_num
//! ```

mod exec;
#[cfg(test)]
mod tests;

use regex::Regex;
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use crate::pipeline::Node;
use crate::registry::{Category, NodeSpec};
use exec::Lister;

/// Node type marker.
pub struct GetFileNames;

/// Which filesystem entries are emitted.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum EntryFilter {
    /// Regular files only.
    #[default]
    Files,
    /// Directories only.
    Directories,
    /// Both files and directories.
    All,
}

/// One path/pattern rule to scan.
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct FileFilter {
    /// File, folder, or glob pattern (relative to the definition/project folder).
    pub path: String,
    /// Optional regex that a file name must match.
    #[serde(default)]
    pub include: Option<String>,
    /// Optional regex that excludes matching file names.
    #[serde(default)]
    pub exclude: Option<String>,
    /// Recurse into sub-folders when `path` is a folder (default `false`).
    #[serde(default)]
    pub recursive: bool,
}

/// Config of [`GetFileNames`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct GetFileNamesConfig {
    /// One or more paths/patterns to scan.
    pub paths: Vec<FileFilter>,
    /// Which entry kinds to emit (`files`, `directories`, or `all`).
    #[serde(default)]
    pub filter: EntryFilter,
    /// Maximum number of records to emit (omit for all).
    #[serde(default)]
    pub limit: Option<usize>,
    /// Optional 1-based sequence field added to each record.
    #[serde(default)]
    pub row_number_field: Option<String>,
}

/// Built-in metadata column names (used to reject clashing `row_number_field`).
const RESERVED_FIELDS: [&str; 8] = [
    "filename",
    "short_filename",
    "path",
    "type",
    "extension",
    "size",
    "last_modified",
    "uri",
];

impl NodeSpec for GetFileNames {
    const TYPE: &'static str = "get_file_names";
    const CATEGORY: Category = Category::Input;
    const ICON: &'static str = "folder-search";
    type Config = GetFileNamesConfig;
    const DESCRIPTION: &'static str = "Lists files or folders matching path, glob, or regex rules and emits one record per match with file metadata.";
    const EXAMPLE: &'static str = r#"- id: list_csvs
  type: get_file_names
  paths:
    - { path: data/in, include: ".*\\.csv$", recursive: true }
  filter: files
  row_number_field: row_num
"#;

    /// Validates all paths, regexes, limit, and optional row number field.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        Ok(Box::new(Lister::new(check(config)?)))
    }
}

/// Compiled rule ready to scan.
pub(super) struct CompiledRule {
    /// Raw path or glob pattern.
    pub(super) path: String,
    /// Compiled include regex.
    pub(super) include: Option<Regex>,
    /// Compiled exclude regex.
    pub(super) exclude: Option<Regex>,
    /// Whether to recurse into subdirectories.
    pub(super) recursive: bool,
}

/// Checked config of [`GetFileNames`].
pub(super) struct Checked {
    /// Compiled scan rules.
    pub(super) rules: Vec<CompiledRule>,
    /// Which entry kinds to keep.
    pub(super) filter: EntryFilter,
    /// Optional record cap.
    pub(super) limit: Option<usize>,
    /// Optional 1-based row number column name.
    pub(super) row_number_field: Option<String>,
}

/// Validates config and compiles include/exclude regexes.
fn check(c: GetFileNamesConfig) -> Result<Checked, Diagnostic> {
    if c.paths.is_empty() {
        return Err(
            Diagnostic::error("Give at least one entry under \"paths\".")
                .at_path(KeyPath::root().key("paths")),
        );
    }
    let mut rules = Vec::with_capacity(c.paths.len());
    for (i, p) in c.paths.into_iter().enumerate() {
        let base = KeyPath::root().key("paths").index(i);
        if p.path.trim().is_empty() {
            return Err(Diagnostic::error("\"path\" can't be empty.").at_path(base.key("path")));
        }
        let include = p
            .include
            .map(|r| compile_regex(&r, base.clone().key("include")))
            .transpose()?;
        let exclude = p
            .exclude
            .map(|r| compile_regex(&r, base.clone().key("exclude")))
            .transpose()?;
        rules.push(CompiledRule {
            path: p.path,
            include,
            exclude,
            recursive: p.recursive,
        });
    }
    if c.limit == Some(0) {
        return Err(Diagnostic::error(
            "\"limit\" must be at least 1, or leave it out for no limit.",
        )
        .at_path(KeyPath::root().key("limit")));
    }
    if let Some(ref f) = c.row_number_field {
        let at = KeyPath::root().key("row_number_field");
        if f.trim().is_empty() {
            return Err(Diagnostic::error("\"row_number_field\" can't be empty.").at_path(at));
        }
        if RESERVED_FIELDS.contains(&f.as_str()) {
            return Err(Diagnostic::error(format!(
                "\"{f}\" is already a metadata field. Pick another \"row_number_field\"."
            ))
            .at_path(at));
        }
    }
    Ok(Checked {
        rules,
        filter: c.filter,
        limit: c.limit,
        row_number_field: c.row_number_field,
    })
}

/// Compiles regex `pat`, pointing errors at `at`.
fn compile_regex(pat: &str, at: KeyPath) -> Result<Regex, Diagnostic> {
    Regex::new(pat).map_err(|e| {
        Diagnostic::error(format!("\"{pat}\" is not a valid regular expression."))
            .with_detail(e.to_string())
            .at_path(at)
    })
}
