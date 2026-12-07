//! `de_serialize_from_file`: reads record batches from a binary Arrow IPC file
//! previously written by `serialize_to_file`.
//!
//! ```yaml
//! - id: load_cube
//!   type: de_serialize_from_file
//!   file: cache/orders.arrow
//! ```

use std::fs::File;
use std::path::PathBuf;

use arrow_ipc::reader::FileReader;
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};

/// Node type marker.
pub struct DeSerializeFromFile;

/// Config of [`DeSerializeFromFile`].
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct DeSerializeFromFileConfig {
    /// Path to the Arrow IPC file (relative to the definition folder).
    pub file: String,
    /// Optional maximum number of records to emit.
    #[serde(default)]
    pub limit: Option<usize>,
}

impl NodeSpec for DeSerializeFromFile {
    const TYPE: &'static str = "de_serialize_from_file";
    const CATEGORY: Category = Category::Input;
    const ICON: &'static str = "hard-drive-upload";
    type Config = DeSerializeFromFileConfig;
    const DESCRIPTION: &'static str = "Reads serialized Arrow IPC record batches back from a file written by `serialize_to_file`.";
    const EXAMPLE: &'static str = r#"- id: load_cube
  type: de_serialize_from_file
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

/// Runnable `de_serialize_from_file` node.
struct Runner {
    /// Validated config.
    config: DeSerializeFromFileConfig,
}

impl Node for Runner {
    /// Streams batches from the Arrow IPC file up to `limit` if configured.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let path = PathBuf::from(io.vars.place(&self.config.file, None)?.shown());
            let file = File::open(&path).map_err(|e| {
                Diagnostic::error(format!("Cannot open \"{}\": {e}", path.display()))
            })?;
            let reader = FileReader::try_new(file, None).map_err(|e| {
                Diagnostic::error(format!(
                    "Invalid Arrow IPC file \"{}\": {e}",
                    path.display()
                ))
            })?;

            let mut emitted = 0usize;
            for batch_res in reader {
                if io.env.cancel.is_cancelled() {
                    break;
                }
                let mut batch = batch_res.map_err(|e| {
                    Diagnostic::error(format!(
                        "Failed reading Arrow IPC batch from \"{}\": {e}",
                        path.display()
                    ))
                })?;
                if let Some(lim) = self.config.limit {
                    if emitted >= lim {
                        break;
                    }
                    let rem = lim - emitted;
                    if batch.num_rows() > rem {
                        batch = batch.slice(0, rem);
                    }
                }
                emitted += batch.num_rows();
                if batch.num_rows() > 0 && !io.output.send(batch).await {
                    break;
                }
            }
            Ok(())
        })
    }
}
