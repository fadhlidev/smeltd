//! `load_file_content_in_memory`: reads file contents into a record field
//! (UTF-8 text or base64-encoded binary) together with filename and byte size.
//!
//! ```yaml
//! - id: load_docs
//!   type: load_file_content_in_memory
//!   files:
//!     - data/template.txt
//! ```

use std::path::PathBuf;
use std::sync::Arc;

use arrow_array::builder::{Int64Builder, StringBuilder};
use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use base64::Engine as _;
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};

/// Node type marker.
pub struct LoadFileContentInMemory;

/// Config of [`LoadFileContentInMemory`].
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct LoadFileContentInMemoryConfig {
    /// File paths to load (relative to the definition folder).
    pub files: Vec<String>,
    /// Output column for the loaded content (default `"content"`).
    #[serde(default = "default_content_field")]
    pub content_field: String,
    /// Output column for the file path (default `"filename"`).
    #[serde(default = "default_filename_field")]
    pub filename_field: String,
    /// Output column for the byte size (default `"size"`).
    #[serde(default = "default_size_field")]
    pub size_field: String,
    /// When `true`, encodes raw bytes as standard base64 instead of UTF-8 text.
    #[serde(default)]
    pub binary: bool,
    /// Skip empty files when `true` (default `false`).
    #[serde(default)]
    pub ignore_empty: bool,
}

/// Default `content_field`.
fn default_content_field() -> String {
    "content".to_string()
}

/// Default `filename_field`.
fn default_filename_field() -> String {
    "filename".to_string()
}

/// Default `size_field`.
fn default_size_field() -> String {
    "size".to_string()
}

impl NodeSpec for LoadFileContentInMemory {
    const TYPE: &'static str = "load_file_content_in_memory";
    const CATEGORY: Category = Category::Input;
    const ICON: &'static str = "file-text";
    type Config = LoadFileContentInMemoryConfig;
    const DESCRIPTION: &'static str =
        "Loads the full content of one or more files into memory as text or base64 fields.";
    const EXAMPLE: &'static str = r#"- id: load_docs
  type: load_file_content_in_memory
  files:
    - data/template.txt
"#;

    /// Validates non-empty `files` list.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        if config.files.is_empty() {
            return Err(Diagnostic::error("`files` must contain at least one path.")
                .at_path(KeyPath::root().key("files")));
        }
        Ok(Box::new(Runner { config }))
    }
}

/// Runnable `load_file_content_in_memory` node.
struct Runner {
    /// Validated config.
    config: LoadFileContentInMemoryConfig,
}

impl Node for Runner {
    /// Reads each configured file and emits one record per file.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let mut filenames = StringBuilder::new();
            let mut contents = StringBuilder::new();
            let mut sizes = Int64Builder::new();

            for raw in &self.config.files {
                if io.env.cancel.is_cancelled() {
                    return Ok(());
                }
                let path = PathBuf::from(io.vars.place(raw, None)?.shown());
                let bytes = std::fs::read(&path).map_err(|e| {
                    Diagnostic::error(format!("Cannot read \"{}\": {e}", path.display()))
                })?;
                if self.config.ignore_empty && bytes.is_empty() {
                    continue;
                }
                let content = if self.config.binary {
                    base64::engine::general_purpose::STANDARD.encode(&bytes)
                } else {
                    String::from_utf8(bytes.clone()).map_err(|e| {
                        Diagnostic::error(format!(
                            "File \"{}\" is not valid UTF-8 (set `binary: true` for raw bytes): {e}",
                            path.display()
                        ))
                    })?
                };
                filenames.append_value(path.display().to_string());
                contents.append_value(content);
                sizes.append_value(bytes.len() as i64);
            }

            let schema = Arc::new(Schema::new(vec![
                Field::new(&self.config.filename_field, DataType::Utf8, false),
                Field::new(&self.config.content_field, DataType::Utf8, false),
                Field::new(&self.config.size_field, DataType::Int64, false),
            ]));
            let batch = RecordBatch::try_new(
                schema,
                vec![
                    Arc::new(filenames.finish()) as ArrayRef,
                    Arc::new(contents.finish()) as ArrayRef,
                    Arc::new(sizes.finish()) as ArrayRef,
                ],
            )
            .map_err(|e| {
                Diagnostic::error("Failed to build file content batch.").with_detail(e.to_string())
            })?;
            if batch.num_rows() > 0 {
                let _ = io.output.send(batch).await;
            }
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::nodes::testing::{collect, config};
    use arrow_array::{Int64Array, StringArray};
    use serde_json::json;

    #[tokio::test]
    async fn loads_text_and_binary_files() {
        let dir = tempfile::tempdir().expect("tmp");
        let txt = dir.path().join("hello.txt");
        let bin = dir.path().join("raw.bin");
        std::fs::write(&txt, "hello smeltd").expect("write txt");
        std::fs::write(&bin, [0u8, 255, 16]).expect("write bin");

        let cfg_txt: LoadFileContentInMemoryConfig = config(json!({
            "files": [txt.display().to_string()]
        }));
        let out_txt = collect(
            LoadFileContentInMemory::build(cfg_txt).expect("build"),
            vec![],
        )
        .await
        .expect("run");
        assert_eq!(
            out_txt[0]
                .column(1)
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("str")
                .value(0),
            "hello smeltd"
        );
        assert_eq!(
            out_txt[0]
                .column(2)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("i64")
                .value(0),
            12
        );

        let cfg_bin: LoadFileContentInMemoryConfig = config(json!({
            "files": [bin.display().to_string()],
            "binary": true
        }));
        let out_bin = collect(
            LoadFileContentInMemory::build(cfg_bin).expect("build"),
            vec![],
        )
        .await
        .expect("run");
        assert_eq!(
            out_bin[0]
                .column(1)
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("str")
                .value(0),
            "AP8Q"
        );
    }
}
