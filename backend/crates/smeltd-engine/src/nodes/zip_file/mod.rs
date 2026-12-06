//! `zip_file`: creates standard ZIP archives from source file paths carried in
//! incoming records, with optional post-zip cleanup (`delete` / `move_to`).
//!
//! ```yaml
//! - id: archive_files
//!   type: zip_file
//!   source_field: file_path
//!   target_file: out/bundle.zip    # or target_field: zip_path
//!   entry_name_field: entry_name   # optional; defaults to source basename
//!   compression_level: 6           # 0 (stored) to 9 (smallest)
//!   after_zip: nothing             # nothing (default), delete, or move_to
//! ```

mod exec;
#[cfg(test)]
mod tests;

use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use super::file_read;
use crate::pipeline::Node;
use crate::registry::{Category, NodeSpec};
use exec::Zipper;

/// Node type marker.
pub struct ZipFile;

/// Action taken on each local source file after its archive is committed.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum AfterZip {
    /// Leave source files untouched.
    #[default]
    Nothing,
    /// Delete local source files after zipping.
    Delete,
    /// Move local source files into `move_to_folder` after zipping.
    MoveTo,
}

/// Config of [`ZipFile`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ZipFileConfig {
    /// Incoming text field naming the source file to add to the archive.
    #[schemars(extend("x-smeltd-widget" = "field"))]
    pub source_field: String,
    /// Fixed target `.zip` file path (give this or `target_field`, not both).
    #[serde(default)]
    pub target_file: Option<String>,
    /// Incoming text field naming the target `.zip` file path per record.
    #[serde(default)]
    #[schemars(extend("x-smeltd-widget" = "field"))]
    pub target_field: Option<String>,
    /// Optional incoming text field naming the entry inside the `.zip` archive
    /// (defaults to the source file's basename).
    #[serde(default)]
    #[schemars(extend("x-smeltd-widget" = "field"))]
    pub entry_name_field: Option<String>,
    /// Overwrite an existing target `.zip` file (default `true`); `false` fails
    /// when the target already exists.
    #[serde(default = "yes")]
    pub overwrite: bool,
    /// Deflate compression level, 0 (store) to 9 (smallest), default `6`.
    #[serde(default = "default_level")]
    pub compression_level: i64,
    /// Action on local source files after the archive is written (default `nothing`).
    #[serde(default)]
    pub after_zip: AfterZip,
    /// Destination folder required when `after_zip` is `move_to`.
    #[serde(default)]
    pub move_to_folder: Option<String>,
    /// Optional remote storage profile for reading/writing remote VFS files.
    #[serde(default)]
    pub storage: Option<crate::vfs::StorageRef>,
}

/// Default `true`.
fn yes() -> bool {
    true
}

/// Default compression level (6).
fn default_level() -> i64 {
    6
}

impl NodeSpec for ZipFile {
    const TYPE: &'static str = "zip_file";
    const CATEGORY: Category = Category::Utility;
    const ICON: &'static str = "archive";
    const SINGLE_COPY: bool = true;
    type Config = ZipFileConfig;
    const DESCRIPTION: &'static str =
        "Creates standard ZIP archives from file paths carried in incoming records.";
    const EXAMPLE: &'static str = r#"- id: archive_files
  type: zip_file
  source_field: file_path
  target_file: out/bundle.zip
  compression_level: 6
"#;

    /// Validates source/target fields, compression level, and `after_zip` settings.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        Ok(Box::new(Zipper::new(check(config)?)))
    }
}

/// Where the target `.zip` path comes from.
pub(super) enum Target {
    /// One fixed target `.zip` file.
    Fixed(String),
    /// Per-record target `.zip` path from an incoming field.
    Field(String),
}

/// Validated configuration passed to [`Zipper`].
pub(super) struct Checked {
    /// Incoming source path field.
    pub source_field: String,
    /// Target archive path source.
    pub target: Target,
    /// Optional entry name field.
    pub entry_name_field: Option<String>,
    /// Overwrite existing target archive.
    pub overwrite: bool,
    /// Compression level (0..=9).
    pub compression_level: i64,
    /// Post-zip source action.
    pub after_zip: AfterZip,
    /// Destination folder for `AfterZip::MoveTo`.
    pub move_to_folder: Option<String>,
    /// Optional remote storage profile.
    pub storage: Option<crate::vfs::StorageRef>,
}

/// Validates `config`.
///
/// # Errors
/// Blank `source_field`, missing/both target specs, out-of-range compression
/// level, or missing `move_to_folder` when `after_zip: move_to`.
fn check(config: ZipFileConfig) -> Result<Checked, Diagnostic> {
    if config.source_field.trim().is_empty() {
        return Err(Diagnostic::error("\"source_field\" needs a field name.")
            .at_path(KeyPath::root().key("source_field")));
    }
    let target = match (config.target_file, config.target_field) {
        (Some(_), Some(_)) => {
            return Err(
                Diagnostic::error("Give \"target_file\" or \"target_field\", not both.")
                    .at_path(KeyPath::root().key("target_field")),
            );
        }
        (None, None) => {
            return Err(
                Diagnostic::error("Give either \"target_file\" or \"target_field\".")
                    .at_path(KeyPath::root().key("target_file")),
            );
        }
        (Some(f), None) => {
            file_read::check_file(&f)?;
            Target::Fixed(f)
        }
        (None, Some(f)) => {
            if f.trim().is_empty() {
                return Err(Diagnostic::error("\"target_field\" can't be empty.")
                    .at_path(KeyPath::root().key("target_field")));
            }
            Target::Field(f)
        }
    };
    if let Some(ref e) = config.entry_name_field
        && e.trim().is_empty()
    {
        return Err(Diagnostic::error("\"entry_name_field\" can't be empty.")
            .at_path(KeyPath::root().key("entry_name_field")));
    }
    if !(0..=9).contains(&config.compression_level) {
        return Err(
            Diagnostic::error("\"compression_level\" must be between 0 and 9.")
                .at_path(KeyPath::root().key("compression_level")),
        );
    }
    if config.after_zip == AfterZip::MoveTo {
        match &config.move_to_folder {
            Some(f) if !f.trim().is_empty() => {}
            _ => {
                return Err(Diagnostic::error(
                    "\"move_to_folder\" is required when \"after_zip\" is \"move_to\".",
                )
                .at_path(KeyPath::root().key("move_to_folder")));
            }
        }
    }
    Ok(Checked {
        source_field: config.source_field,
        target,
        entry_name_field: config.entry_name_field,
        overwrite: config.overwrite,
        compression_level: config.compression_level,
        after_zip: config.after_zip,
        move_to_folder: config.move_to_folder,
        storage: config.storage,
    })
}
