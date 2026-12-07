//! `process_files`: copies, moves, or deletes one file per incoming record
//! based on filename columns.
//!
//! ```yaml
//! - id: archive_files
//!   type: process_files
//!   operation: move
//!   source_filename_field: src_path
//!   target_filename_field: dst_path
//! ```

use std::path::PathBuf;

use arrow_cast::display::array_value_to_string;
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};

/// Node type marker.
pub struct ProcessFiles;

/// File operation performed for each record.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum FileOp {
    /// Copy source file to target path.
    Copy,
    /// Move (rename or copy+delete) source file to target path.
    Move,
    /// Delete source file.
    Delete,
}

/// Config of [`ProcessFiles`].
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ProcessFilesConfig {
    /// Operation to perform (`copy`, `move`, or `delete`).
    pub operation: FileOp,
    /// Input column containing source file paths.
    pub source_filename_field: String,
    /// Input column containing destination file paths (required for `copy` and `move`).
    #[serde(default)]
    pub target_filename_field: Option<String>,
    /// Overwrite existing destination files when `true` (default `true`).
    #[serde(default = "default_overwrite")]
    pub overwrite: bool,
}

/// Default `overwrite: true`.
fn default_overwrite() -> bool {
    true
}

impl NodeSpec for ProcessFiles {
    const TYPE: &'static str = "process_files";
    const CATEGORY: Category = Category::Utility;
    const ICON: &'static str = "files";
    type Config = ProcessFilesConfig;
    const DESCRIPTION: &'static str =
        "Copies, moves, or deletes one file per incoming record based on filename columns.";
    const EXAMPLE: &'static str = r#"- id: archive_files
  type: process_files
  operation: move
  source_filename_field: src_path
  target_filename_field: dst_path
"#;

    /// Validates required target field for `copy`/`move`.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        if config.source_filename_field.trim().is_empty() {
            return Err(
                Diagnostic::error("`source_filename_field` must not be blank.")
                    .at_path(KeyPath::root().key("source_filename_field")),
            );
        }
        if matches!(config.operation, FileOp::Copy | FileOp::Move)
            && config
                .target_filename_field
                .as_deref()
                .is_none_or(|s| s.trim().is_empty())
        {
            return Err(Diagnostic::error(
                "`target_filename_field` is required for `copy` and `move`.",
            )
            .at_path(KeyPath::root().key("target_filename_field")));
        }
        Ok(Box::new(Runner { config }))
    }
}

/// Runnable `process_files` node.
struct Runner {
    /// Validated config.
    config: ProcessFilesConfig,
}

impl Node for Runner {
    /// Executes the configured file operation for every row and forwards batches.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            while let Some(batch) = io.input.recv().await {
                if io.env.cancel.is_cancelled() {
                    break;
                }
                let schema = batch.schema();
                let s_idx = schema
                    .index_of(&self.config.source_filename_field)
                    .map_err(|_| {
                        Diagnostic::error(format!(
                            "Column \"{}\" not found in input.",
                            self.config.source_filename_field
                        ))
                    })?;
                let t_idx = match &self.config.target_filename_field {
                    Some(name) => Some(schema.index_of(name).map_err(|_| {
                        Diagnostic::error(format!("Column \"{name}\" not found in input."))
                    })?),
                    None => None,
                };

                let s_col = batch.column(s_idx);
                let t_col = t_idx.map(|i| batch.column(i));
                for row in 0..batch.num_rows() {
                    if s_col.is_null(row) {
                        continue;
                    }
                    let src =
                        PathBuf::from(array_value_to_string(s_col, row).unwrap_or_default().trim());
                    match self.config.operation {
                        FileOp::Delete => {
                            if src.exists() {
                                std::fs::remove_file(&src).map_err(|e| {
                                    Diagnostic::error(format!(
                                        "Cannot delete \"{}\": {e}",
                                        src.display()
                                    ))
                                })?;
                            }
                        }
                        FileOp::Copy | FileOp::Move => {
                            let tc = t_col.expect("validated");
                            if tc.is_null(row) {
                                continue;
                            }
                            let dst = PathBuf::from(
                                array_value_to_string(tc, row).unwrap_or_default().trim(),
                            );
                            if !self.config.overwrite && dst.exists() {
                                continue;
                            }
                            if let Some(parent) = dst.parent()
                                && !parent.as_os_str().is_empty()
                            {
                                std::fs::create_dir_all(parent).map_err(|e| {
                                    Diagnostic::error(format!(
                                        "Cannot create \"{}\": {e}",
                                        parent.display()
                                    ))
                                })?;
                            }
                            if self.config.operation == FileOp::Copy {
                                std::fs::copy(&src, &dst).map_err(|e| {
                                    Diagnostic::error(format!(
                                        "Cannot copy \"{}\" to \"{}\": {e}",
                                        src.display(),
                                        dst.display()
                                    ))
                                })?;
                            } else if std::fs::rename(&src, &dst).is_err() {
                                std::fs::copy(&src, &dst).map_err(|e| {
                                    Diagnostic::error(format!(
                                        "Cannot move \"{}\" to \"{}\": {e}",
                                        src.display(),
                                        dst.display()
                                    ))
                                })?;
                                std::fs::remove_file(&src).map_err(|e| {
                                    Diagnostic::error(format!(
                                        "Cannot remove moved source \"{}\": {e}",
                                        src.display()
                                    ))
                                })?;
                            }
                        }
                    }
                }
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
    use std::sync::Arc;

    use arrow_array::{RecordBatch, StringArray};
    use arrow_schema::{DataType, Field, Schema};
    use serde_json::json;

    use super::*;
    use crate::nodes::testing::{collect, config};

    #[tokio::test]
    async fn copies_and_deletes_files_per_row() {
        let dir = tempfile::tempdir().expect("tmp");
        let src = dir.path().join("a.txt");
        let dst = dir.path().join("b.txt");
        std::fs::write(&src, "payload").expect("write");

        let schema = Arc::new(Schema::new(vec![
            Field::new("src", DataType::Utf8, false),
            Field::new("dst", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec![src.display().to_string()])),
                Arc::new(StringArray::from(vec![dst.display().to_string()])),
            ],
        )
        .expect("batch");

        let copy_cfg: ProcessFilesConfig = config(json!({
            "operation": "copy",
            "source_filename_field": "src",
            "target_filename_field": "dst"
        }));
        collect(
            ProcessFiles::build(copy_cfg).expect("build"),
            vec![batch.clone()],
        )
        .await
        .expect("copy");
        assert_eq!(std::fs::read_to_string(&dst).expect("read"), "payload");

        let del_cfg: ProcessFilesConfig = config(json!({
            "operation": "delete",
            "source_filename_field": "src"
        }));
        collect(ProcessFiles::build(del_cfg).expect("build"), vec![batch])
            .await
            .expect("delete");
        assert!(!src.exists());
    }
}
