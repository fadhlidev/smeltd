//! `file_exists_step`: checks whether the file path in an input column exists
//! on disk and appends a boolean result column (plus optional file-type column).
//!
//! ```yaml
//! - id: check_file
//!   type: file_exists_step
//!   filename_field: path
//!   result_field: exists
//! ```

use std::path::PathBuf;
use std::sync::Arc;

use arrow_array::builder::{BooleanBuilder, StringBuilder};
use arrow_array::{ArrayRef, RecordBatch};
use arrow_cast::display::array_value_to_string;
use arrow_schema::{DataType, Field, Schema};
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};

/// Node type marker.
pub struct FileExistsStep;

/// Config of [`FileExistsStep`].
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct FileExistsStepConfig {
    /// Input column containing the file path to check.
    pub filename_field: String,
    /// Output boolean column name (default `"result"`).
    #[serde(default = "default_result_field")]
    pub result_field: String,
    /// Optional output column recording `"file"`, `"directory"`, or null when missing.
    #[serde(default)]
    pub file_type_field: Option<String>,
}

/// Default `result_field`.
fn default_result_field() -> String {
    "result".to_string()
}

impl NodeSpec for FileExistsStep {
    const TYPE: &'static str = "file_exists_step";
    const CATEGORY: Category = Category::Lookup;
    const ICON: &'static str = "file-check";
    type Config = FileExistsStepConfig;
    const DESCRIPTION: &'static str = "Checks for each incoming record whether the path in `filename_field` exists on disk and appends a boolean flag.";
    const EXAMPLE: &'static str = r#"- id: check_file
  type: file_exists_step
  filename_field: path
  result_field: exists
"#;

    /// Validates non-blank `filename_field` and `result_field`.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        if config.filename_field.trim().is_empty() {
            return Err(Diagnostic::error("`filename_field` must not be blank.")
                .at_path(KeyPath::root().key("filename_field")));
        }
        if config.result_field.trim().is_empty() {
            return Err(Diagnostic::error("`result_field` must not be blank.")
                .at_path(KeyPath::root().key("result_field")));
        }
        Ok(Box::new(Runner { config }))
    }
}

/// Runnable `file_exists_step` node.
struct Runner {
    /// Validated config.
    config: FileExistsStepConfig,
}

impl Node for Runner {
    /// Checks each row's path and appends the boolean (and optional kind) columns.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            while let Some(batch) = io.input.recv().await {
                if io.env.cancel.is_cancelled() {
                    break;
                }
                let schema = batch.schema();
                let idx = schema.index_of(&self.config.filename_field).map_err(|_| {
                    Diagnostic::error(format!(
                        "Column \"{}\" not found in input.",
                        self.config.filename_field
                    ))
                })?;
                let col = batch.column(idx);
                let mut exists_b = BooleanBuilder::with_capacity(batch.num_rows());
                let mut type_b = StringBuilder::new();

                for row in 0..batch.num_rows() {
                    if col.is_null(row) {
                        exists_b.append_value(false);
                        type_b.append_null();
                        continue;
                    }
                    let raw = array_value_to_string(col, row).unwrap_or_default();
                    let p = PathBuf::from(raw.trim());
                    match std::fs::metadata(&p) {
                        Ok(m) => {
                            exists_b.append_value(true);
                            type_b.append_value(if m.is_dir() { "directory" } else { "file" });
                        }
                        Err(_) => {
                            exists_b.append_value(false);
                            type_b.append_null();
                        }
                    }
                }

                let mut fields: Vec<Arc<Field>> = schema.fields().iter().cloned().collect();
                let mut cols = batch.columns().to_vec();
                fields.push(Arc::new(Field::new(
                    &self.config.result_field,
                    DataType::Boolean,
                    false,
                )));
                cols.push(Arc::new(exists_b.finish()) as ArrayRef);

                if let Some(ft) = &self.config.file_type_field {
                    fields.push(Arc::new(Field::new(ft, DataType::Utf8, true)));
                    cols.push(Arc::new(type_b.finish()) as ArrayRef);
                }

                let out =
                    RecordBatch::try_new(Arc::new(Schema::new(fields)), cols).map_err(|e| {
                        Diagnostic::error("Failed to append file_exists columns.")
                            .with_detail(e.to_string())
                    })?;
                if !io.output.send(out).await {
                    break;
                }
            }
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use arrow_array::{Array, BooleanArray, StringArray};
    use serde_json::json;

    use super::*;
    use crate::nodes::testing::{collect, config};

    #[tokio::test]
    async fn checks_existing_and_missing_files() {
        let dir = tempfile::tempdir().expect("tmp");
        let existing = dir.path().join("a.txt");
        std::fs::write(&existing, "ok").expect("write");
        let missing = dir.path().join("nope.txt");

        let schema = Arc::new(Schema::new(vec![Field::new("path", DataType::Utf8, true)]));
        let batch = RecordBatch::try_new(
            schema,
            vec![Arc::new(StringArray::from(vec![
                Some(existing.display().to_string()),
                Some(missing.display().to_string()),
                None,
            ]))],
        )
        .expect("batch");

        let cfg: FileExistsStepConfig = config(json!({
            "filename_field": "path",
            "result_field": "exists",
            "file_type_field": "kind"
        }));
        let out = collect(FileExistsStep::build(cfg).expect("build"), vec![batch])
            .await
            .expect("run");
        let exists = out[0]
            .column(1)
            .as_any()
            .downcast_ref::<BooleanArray>()
            .expect("bool");
        let kinds = out[0]
            .column(2)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("str");
        assert!(exists.value(0));
        assert_eq!(kinds.value(0), "file");
        assert!(!exists.value(1));
        assert!(kinds.is_null(1));
        assert!(!exists.value(2));
    }
}
