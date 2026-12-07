//! `serialize_to_file`: writes incoming record batches to a binary Arrow IPC
//! file so another pipeline can read them back with `de_serialize_from_file`.
//!
//! ```yaml
//! - id: save_cube
//!   type: serialize_to_file
//!   file: cache/orders.arrow
//! ```

use std::fs::File;
use std::path::PathBuf;

use arrow_ipc::writer::FileWriter;
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};

/// Node type marker.
pub struct SerializeToFile;

/// Config of [`SerializeToFile`].
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SerializeToFileConfig {
    /// Destination path for the Arrow IPC file (relative to the definition folder).
    pub file: String,
    /// Create missing parent directories automatically (default `true`).
    #[serde(default = "default_create_parent")]
    pub create_parent: bool,
}

/// Default `create_parent: true`.
fn default_create_parent() -> bool {
    true
}

impl NodeSpec for SerializeToFile {
    const TYPE: &'static str = "serialize_to_file";
    const CATEGORY: Category = Category::Output;
    const ICON: &'static str = "hard-drive-download";
    type Config = SerializeToFileConfig;
    const DESCRIPTION: &'static str =
        "Serializes incoming record batches to a binary Arrow IPC file and passes them downstream.";
    const EXAMPLE: &'static str = r#"- id: save_cube
  type: serialize_to_file
  file: cache/orders.arrow
"#;

    /// Validates non-blank `file`.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        if config.file.trim().is_empty() {
            return Err(
                Diagnostic::error("`file` must not be blank.").at_path(KeyPath::root().key("file"))
            );
        }
        Ok(Box::new(Runner { config }))
    }
}

/// Runnable `serialize_to_file` node.
struct Runner {
    /// Validated config.
    config: SerializeToFileConfig,
}

impl Node for Runner {
    /// Writes every incoming batch to an Arrow IPC file and forwards it downstream.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let path = PathBuf::from(io.vars.place(&self.config.file, None)?.shown());
            if self.config.create_parent
                && let Some(parent) = path.parent()
                && !parent.as_os_str().is_empty()
            {
                std::fs::create_dir_all(parent).map_err(|e| {
                    Diagnostic::error(format!(
                        "Cannot create directory \"{}\": {e}",
                        parent.display()
                    ))
                })?;
            }

            let mut writer: Option<FileWriter<File>> = None;
            while let Some(batch) = io.input.recv().await {
                if io.env.cancel.is_cancelled() {
                    break;
                }
                if writer.is_none() {
                    let f = File::create(&path).map_err(|e| {
                        Diagnostic::error(format!("Cannot create \"{}\": {e}", path.display()))
                    })?;
                    let w = FileWriter::try_new(f, batch.schema().as_ref()).map_err(|e| {
                        Diagnostic::error(format!(
                            "Failed to initialize Arrow IPC writer for \"{}\": {e}",
                            path.display()
                        ))
                    })?;
                    writer = Some(w);
                }
                if let Some(w) = writer.as_mut() {
                    w.write(&batch).map_err(|e| {
                        Diagnostic::error(format!(
                            "Failed writing Arrow IPC batch to \"{}\": {e}",
                            path.display()
                        ))
                    })?;
                }
                let _ = io.output.send(batch).await;
            }
            if let Some(mut w) = writer {
                w.finish().map_err(|e| {
                    Diagnostic::error(format!(
                        "Failed finishing Arrow IPC file \"{}\": {e}",
                        path.display()
                    ))
                })?;
            }
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{Int64Array, RecordBatch, StringArray};
    use arrow_schema::{DataType, Field, Schema};
    use serde_json::json;

    use super::*;
    use crate::nodes::de_serialize_from_file::{DeSerializeFromFile, DeSerializeFromFileConfig};
    use crate::nodes::testing::{collect, config};

    #[tokio::test]
    async fn round_trips_record_batches_via_arrow_ipc() {
        let dir = tempfile::tempdir().expect("tmp");
        let path = dir.path().join("cube.arrow");
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![1, 2])),
                Arc::new(StringArray::from(vec!["Alice", "Bob"])),
            ],
        )
        .expect("batch");

        let w_cfg: SerializeToFileConfig = config(json!({ "file": path.display().to_string() }));
        let passthrough = collect(
            SerializeToFile::build(w_cfg).expect("build"),
            vec![batch.clone()],
        )
        .await
        .expect("write");
        assert_eq!(passthrough.len(), 1);

        let r_cfg: DeSerializeFromFileConfig =
            config(json!({ "file": path.display().to_string() }));
        let read_back = collect(DeSerializeFromFile::build(r_cfg).expect("build"), vec![])
            .await
            .expect("read");
        assert_eq!(read_back.len(), 1);
        assert_eq!(read_back[0], batch);
    }
}
