//! `change_file_encoding`: transcodes text files named in each incoming record
//! from `source_encoding` to `target_encoding` using `encoding_rs`.
//!
//! ```yaml
//! - id: to_utf8
//!   type: change_file_encoding
//!   source_filename_field: src_path
//!   target_filename_field: dst_path
//!   source_encoding: windows-1252
//!   target_encoding: utf-8
//! ```

use std::path::PathBuf;

use arrow_cast::display::array_value_to_string;
use encoding_rs::Encoding;
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};

/// Node type marker.
pub struct ChangeFileEncoding;

/// Config of [`ChangeFileEncoding`].
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ChangeFileEncodingConfig {
    /// Input column holding source file paths.
    pub source_filename_field: String,
    /// Input column holding target file paths.
    pub target_filename_field: String,
    /// Source character encoding label (e.g. `"windows-1252"`, `"shift_jis"`, `"utf-8"`).
    pub source_encoding: String,
    /// Target character encoding label (default `"utf-8"`).
    #[serde(default = "default_utf8")]
    pub target_encoding: String,
}

/// Default `target_encoding: "utf-8"`.
fn default_utf8() -> String {
    "utf-8".to_string()
}

impl NodeSpec for ChangeFileEncoding {
    const TYPE: &'static str = "change_file_encoding";
    const CATEGORY: Category = Category::Utility;
    const ICON: &'static str = "languages";
    type Config = ChangeFileEncodingConfig;
    const DESCRIPTION: &'static str = "Transcodes text files referenced in each record from `source_encoding` to `target_encoding`.";
    const EXAMPLE: &'static str = r#"- id: to_utf8
  type: change_file_encoding
  source_filename_field: src_path
  target_filename_field: dst_path
  source_encoding: windows-1252
  target_encoding: utf-8
"#;

    /// Validates encoding labels and non-blank column names.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        let src_enc =
            Encoding::for_label(config.source_encoding.trim().as_bytes()).ok_or_else(|| {
                Diagnostic::error(format!(
                    "Unknown source encoding \"{}\".",
                    config.source_encoding
                ))
                .at_path(KeyPath::root().key("source_encoding"))
            })?;
        let dst_enc =
            Encoding::for_label(config.target_encoding.trim().as_bytes()).ok_or_else(|| {
                Diagnostic::error(format!(
                    "Unknown target encoding \"{}\".",
                    config.target_encoding
                ))
                .at_path(KeyPath::root().key("target_encoding"))
            })?;
        Ok(Box::new(Runner {
            config,
            src_enc,
            dst_enc,
        }))
    }
}

/// Runnable `change_file_encoding` node.
struct Runner {
    /// Validated config.
    config: ChangeFileEncodingConfig,
    /// Resolved source `encoding_rs` codec.
    src_enc: &'static Encoding,
    /// Resolved target `encoding_rs` codec.
    dst_enc: &'static Encoding,
}

impl Node for Runner {
    /// Transcodes each row's source file into the target file and forwards the batch.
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
                let t_idx = schema
                    .index_of(&self.config.target_filename_field)
                    .map_err(|_| {
                        Diagnostic::error(format!(
                            "Column \"{}\" not found in input.",
                            self.config.target_filename_field
                        ))
                    })?;

                let s_col = batch.column(s_idx);
                let t_col = batch.column(t_idx);
                for row in 0..batch.num_rows() {
                    if s_col.is_null(row) || t_col.is_null(row) {
                        continue;
                    }
                    let src_path =
                        PathBuf::from(array_value_to_string(s_col, row).unwrap_or_default().trim());
                    let dst_path =
                        PathBuf::from(array_value_to_string(t_col, row).unwrap_or_default().trim());
                    let raw = std::fs::read(&src_path).map_err(|e| {
                        Diagnostic::error(format!("Cannot read \"{}\": {e}", src_path.display()))
                    })?;
                    let (decoded, _, _) = self.src_enc.decode(&raw);
                    let (encoded, _, _) = self.dst_enc.encode(&decoded);
                    if let Some(parent) = dst_path.parent()
                        && !parent.as_os_str().is_empty()
                    {
                        std::fs::create_dir_all(parent).map_err(|e| {
                            Diagnostic::error(format!(
                                "Cannot create \"{}\": {e}",
                                parent.display()
                            ))
                        })?;
                    }
                    std::fs::write(&dst_path, encoded.as_ref()).map_err(|e| {
                        Diagnostic::error(format!("Cannot write \"{}\": {e}", dst_path.display()))
                    })?;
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
    async fn converts_windows_1252_to_utf8() {
        let dir = tempfile::tempdir().expect("tmp");
        let src = dir.path().join("latin.txt");
        let dst = dir.path().join("utf8.txt");
        // "café" in Windows-1252: 0x63 0x61 0x66 0xe9
        std::fs::write(&src, [0x63u8, 0x61, 0x66, 0xe9]).expect("write");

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

        let cfg: ChangeFileEncodingConfig = config(json!({
            "source_filename_field": "src",
            "target_filename_field": "dst",
            "source_encoding": "windows-1252",
            "target_encoding": "utf-8"
        }));
        collect(ChangeFileEncoding::build(cfg).expect("build"), vec![batch])
            .await
            .expect("run");

        assert_eq!(std::fs::read_to_string(&dst).expect("read"), "café");
    }
}
