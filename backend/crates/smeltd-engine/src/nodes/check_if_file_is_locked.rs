//! `check_if_file_is_locked`: checks for each incoming record whether the file
//! named in `filename_field` is locked or unwritable and appends a boolean flag.
//!
//! ```yaml
//! - id: check_lock
//!   type: check_if_file_is_locked
//!   filename_field: path
//!   result_field: is_locked
//! ```

use std::fs::OpenOptions;
use std::path::PathBuf;
use std::sync::Arc;

use arrow_array::builder::BooleanBuilder;
use arrow_array::{ArrayRef, RecordBatch};
use arrow_cast::display::array_value_to_string;
use arrow_schema::{DataType, Field, Schema};
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};

/// Node type marker.
pub struct CheckIfFileIsLocked;

/// Config of [`CheckIfFileIsLocked`].
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct CheckIfFileIsLockedConfig {
    /// Input column containing file paths to test.
    pub filename_field: String,
    /// Output boolean column (`true` if the file cannot be opened for write/lock; default `"is_locked"`).
    #[serde(default = "default_result_field")]
    pub result_field: String,
}

/// Default `result_field`.
fn default_result_field() -> String {
    "is_locked".to_string()
}

impl NodeSpec for CheckIfFileIsLocked {
    const TYPE: &'static str = "check_if_file_is_locked";
    const CATEGORY: Category = Category::Lookup;
    const ICON: &'static str = "lock";
    type Config = CheckIfFileIsLockedConfig;
    const DESCRIPTION: &'static str = "Checks whether each record's file is currently locked or unavailable for exclusive write access.";
    const EXAMPLE: &'static str = r#"- id: check_lock
  type: check_if_file_is_locked
  filename_field: path
  result_field: is_locked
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

/// Returns `true` when `path` exists and cannot be opened for read+write access.
fn probe_locked(path: &std::path::Path) -> bool {
    if !path.exists() {
        return false;
    }
    match OpenOptions::new().read(true).write(true).open(path) {
        Ok(file) => file.try_lock().is_err(),
        Err(_) => true,
    }
}

/// Runnable `check_if_file_is_locked` node.
struct Runner {
    /// Validated config.
    config: CheckIfFileIsLockedConfig,
}

impl Node for Runner {
    /// Checks each row's file lock state and appends `result_field`.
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
                let mut res_b = BooleanBuilder::with_capacity(batch.num_rows());
                for row in 0..batch.num_rows() {
                    let locked = if col.is_null(row) {
                        false
                    } else {
                        let p = PathBuf::from(
                            array_value_to_string(col, row).unwrap_or_default().trim(),
                        );
                        probe_locked(&p)
                    };
                    res_b.append_value(locked);
                }

                let mut fields: Vec<Arc<Field>> = schema.fields().iter().cloned().collect();
                fields.push(Arc::new(Field::new(
                    &self.config.result_field,
                    DataType::Boolean,
                    false,
                )));
                let mut cols = batch.columns().to_vec();
                cols.push(Arc::new(res_b.finish()) as ArrayRef);
                let out =
                    RecordBatch::try_new(Arc::new(Schema::new(fields)), cols).map_err(|e| {
                        Diagnostic::error("Failed to append lock status column.")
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
    use arrow_array::{BooleanArray, StringArray};
    use serde_json::json;

    use super::*;
    use crate::nodes::testing::{collect, config};

    #[tokio::test]
    async fn reports_unlocked_for_normal_file() {
        let dir = tempfile::tempdir().expect("tmp");
        let f = dir.path().join("open.txt");
        std::fs::write(&f, "data").expect("write");

        let schema = Arc::new(Schema::new(vec![Field::new("path", DataType::Utf8, false)]));
        let batch = RecordBatch::try_new(
            schema,
            vec![Arc::new(StringArray::from(vec![f.display().to_string()]))],
        )
        .expect("batch");

        let cfg: CheckIfFileIsLockedConfig = config(json!({
            "filename_field": "path",
            "result_field": "locked"
        }));
        let out = collect(CheckIfFileIsLocked::build(cfg).expect("build"), vec![batch])
            .await
            .expect("run");
        let locked = out[0]
            .column(1)
            .as_any()
            .downcast_ref::<BooleanArray>()
            .expect("bool");
        assert!(!locked.value(0));
    }
}
