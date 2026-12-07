//! `get_subfolder_names`: scans one or more parent directories and emits one
//! record per subfolder with name, path, and last-modified metadata.
//!
//! ```yaml
//! - id: list_dirs
//!   type: get_subfolder_names
//!   directories:
//!     - data/partitions
//!   recursive: true
//! ```

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::UNIX_EPOCH;

use arrow_array::builder::{StringBuilder, TimestampMicrosecondBuilder};
use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use crate::pipeline::{BATCH_ROWS, Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};
use crate::types::TIMESTAMP_TZ;

/// Node type marker.
pub struct GetSubfolderNames;

/// Config of [`GetSubfolderNames`].
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct GetSubfolderNamesConfig {
    /// Parent directories to scan (relative to the definition folder).
    pub directories: Vec<String>,
    /// Recurse into nested subdirectories (default `false`).
    #[serde(default)]
    pub recursive: bool,
    /// Optional maximum number of subfolder records to emit.
    #[serde(default)]
    pub limit: Option<usize>,
}

impl NodeSpec for GetSubfolderNames {
    const TYPE: &'static str = "get_subfolder_names";
    const CATEGORY: Category = Category::Input;
    const ICON: &'static str = "folder-tree";
    type Config = GetSubfolderNamesConfig;
    const DESCRIPTION: &'static str = "Reads one or more parent folders and emits one record per subfolder with path and timestamp metadata.";
    const EXAMPLE: &'static str = r#"- id: list_dirs
  type: get_subfolder_names
  directories:
    - data/partitions
  recursive: true
"#;

    /// Validates non-empty `directories` list.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        if config.directories.is_empty() {
            return Err(
                Diagnostic::error("`directories` must contain at least one folder path.")
                    .at_path(KeyPath::root().key("directories")),
            );
        }
        Ok(Box::new(Runner { config }))
    }
}

/// Collects subdirectories under `dir` (recursively when `recursive` is true).
fn collect_subdirs(dir: &Path, recursive: bool, out: &mut Vec<PathBuf>) -> Result<(), Diagnostic> {
    let entries = std::fs::read_dir(dir)
        .map_err(|e| Diagnostic::error(format!("Cannot read directory {}: {e}", dir.display())))?;
    let mut children = Vec::new();
    for entry in entries {
        let entry = entry.map_err(|e| Diagnostic::error(e.to_string()))?;
        let path = entry.path();
        if path.is_dir() {
            children.push(path);
        }
    }
    children.sort();
    for child in children {
        out.push(child.clone());
        if recursive {
            collect_subdirs(&child, true, out)?;
        }
    }
    Ok(())
}

/// Runnable `get_subfolder_names` node.
struct Runner {
    /// Validated config.
    config: GetSubfolderNamesConfig,
}

impl Node for Runner {
    /// Walks configured directories and emits subfolder metadata records.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let mut dirs = Vec::new();
            for raw in &self.config.directories {
                let path = PathBuf::from(io.vars.place(raw, None)?.shown());
                if !path.is_dir() {
                    return Err(Diagnostic::error(format!(
                        "Directory not found: \"{}\".",
                        path.display()
                    )));
                }
                collect_subdirs(&path, self.config.recursive, &mut dirs)?;
            }
            if let Some(limit) = self.config.limit {
                dirs.truncate(limit);
            }

            let schema = Arc::new(Schema::new(vec![
                Field::new("folder_name", DataType::Utf8, false),
                Field::new("short_folder_name", DataType::Utf8, false),
                Field::new("path", DataType::Utf8, false),
                Field::new(
                    "last_modified",
                    DataType::Timestamp(TimeUnit::Microsecond, Some(TIMESTAMP_TZ.into())),
                    true,
                ),
            ]));

            for chunk in dirs.chunks(BATCH_ROWS) {
                if io.env.cancel.is_cancelled() {
                    break;
                }
                let mut full_b = StringBuilder::new();
                let mut short_b = StringBuilder::new();
                let mut parent_b = StringBuilder::new();
                let mut mtime_b = TimestampMicrosecondBuilder::new().with_timezone(TIMESTAMP_TZ);

                for p in chunk {
                    full_b.append_value(p.display().to_string());
                    short_b
                        .append_value(p.file_name().and_then(|s| s.to_str()).unwrap_or_default());
                    parent_b.append_value(
                        p.parent()
                            .map(|d| d.display().to_string())
                            .unwrap_or_default(),
                    );
                    let ts = std::fs::metadata(p)
                        .ok()
                        .and_then(|m| m.modified().ok())
                        .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
                        .and_then(|d| i64::try_from(d.as_micros()).ok());
                    mtime_b.append_option(ts);
                }

                let batch = RecordBatch::try_new(
                    Arc::clone(&schema),
                    vec![
                        Arc::new(full_b.finish()) as ArrayRef,
                        Arc::new(short_b.finish()) as ArrayRef,
                        Arc::new(parent_b.finish()) as ArrayRef,
                        Arc::new(mtime_b.finish()) as ArrayRef,
                    ],
                )
                .map_err(|e| {
                    Diagnostic::error("Failed to build subfolder batch.").with_detail(e.to_string())
                })?;
                if !io.output.send(batch).await {
                    break;
                }
            }
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::nodes::testing::{collect, config};
    use arrow_array::{Array, StringArray};
    use serde_json::json;

    #[tokio::test]
    async fn lists_subfolders_recursively() {
        let dir = tempfile::tempdir().expect("tmp");
        std::fs::create_dir_all(dir.path().join("alpha/nested")).expect("mkdir");
        std::fs::create_dir_all(dir.path().join("beta")).expect("mkdir");
        std::fs::write(dir.path().join("file.txt"), "ignore").expect("write");

        let cfg: GetSubfolderNamesConfig = config(json!({
            "directories": [dir.path().display().to_string()],
            "recursive": true
        }));
        let out = collect(GetSubfolderNames::build(cfg).expect("build"), vec![])
            .await
            .expect("run");
        assert_eq!(out.len(), 1);
        let shorts = out[0]
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("str");
        let names: Vec<&str> = (0..shorts.len()).map(|i| shorts.value(i)).collect();
        assert_eq!(names, vec!["alpha", "nested", "beta"]);
    }
}
