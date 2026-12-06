//! `fixed_file_input`: reads records from fixed-width text files, in any
//! common character set, optionally gzip-compressed or inside a zip archive.
//!
//! ```yaml
//! - id: ledger
//!   type: fixed_file_input
//!   file: in/ledger.txt
//!   header: false
//!   encoding: UTF-8
//!   fields:
//!     - { name: id, type: integer, width: 6 }
//!     - { name: name, width: 20 }
//!     - { name: day, type: date, width: 8, format: { mask: "%Y%m%d" } }
//! ```
//!
//! Every field declares its `width` in characters; leading and trailing spaces
//! are trimmed, empty values become null, and values are typed through
//! smeltd's standard converters. Delegates to `text_file_input`'s streaming
//! fixed-width reader so memory stays bounded whatever the file size.

use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::Diagnostic;

use super::file_read::TextField;
use super::text_file_input::{Compression, TextFileInput, TextFileInputConfig, TextFormat};
use crate::pipeline::Node;
use crate::registry::{Category, NodeSpec};

/// Node type marker.
pub struct FixedFileInput;

/// Config of [`FixedFileInput`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct FixedFileInputConfig {
    /// File to read, or a glob pattern such as `in/*.txt`. Relative names start
    /// at the definition's folder, else the project folder. Supports `.gz`,
    /// `.zip!`, and remote VFS URLs.
    pub file: String,
    /// Login for remote files (`s3://`, `gs://`, `azblob://`, `ftp://`,
    /// `sftp://`, `http://`): the name of a file in `storages/`.
    #[serde(default)]
    pub storage: Option<crate::vfs::StorageRef>,
    /// Whether the first line is a header to skip (default `false`).
    #[serde(default)]
    pub header: bool,
    /// Character set of the file, e.g. `UTF-8`, `windows-1252`, `UTF-16LE`.
    #[serde(default = "utf8")]
    pub encoding: String,
    /// Compression of the file (`none` or `gzip`).
    #[serde(default)]
    pub compression: Compression,
    /// Optional extra text field holding the source file path for each record.
    #[serde(default)]
    pub file_name_field: Option<String>,
    /// Fields of every record, in order; each field must set `width`.
    pub fields: Vec<TextField>,
}

/// Default character set.
fn utf8() -> String {
    "UTF-8".to_owned()
}

impl NodeSpec for FixedFileInput {
    const TYPE: &'static str = "fixed_file_input";
    const CATEGORY: Category = Category::Input;
    const ICON: &'static str = "align-left";
    type Config = FixedFileInputConfig;
    const DESCRIPTION: &'static str = "Reads records from fixed-width text files where each field occupies a fixed character width.";
    const EXAMPLE: &'static str = r#"- id: ledger
  type: fixed_file_input
  file: in/ledger.txt
  header: false
  fields:
    - { name: id, type: integer, width: 6 }
    - { name: name, width: 20 }
    - { name: day, type: date, width: 8, format: { mask: "%Y%m%d" } }
"#;

    /// Validates the fixed-width config and delegates to `TextFileInput`.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        TextFileInput::build(TextFileInputConfig {
            file: config.file,
            storage: config.storage,
            format: TextFormat::Fixed,
            header: config.header,
            delimiter: None,
            quote: None,
            encoding: config.encoding,
            compression: config.compression,
            file_name_field: config.file_name_field,
            fields: config.fields,
        })
    }
}

#[cfg(test)]
mod tests {
    use arrow_array::cast::AsArray as _;
    use arrow_array::types::Int64Type;
    use serde_json::json;

    use super::*;
    use crate::nodes::file_read::tests::{temp_dir, text};
    use crate::nodes::testing::config;
    use crate::pipeline::{run_detached, run_detached_rejecting};

    /// Reads fixed-width rows with trimming, nulls, and typed conversion.
    #[tokio::test]
    async fn reads_fixed_width_file() {
        let dir = temp_dir("fixed");
        let path = dir.join("data.txt");
        std::fs::write(&path, "   1  ann     \n   2          \n  10  bob     \n").expect("write");
        let node = FixedFileInput::build(config(json!({
            "file": text(&path),
            "fields": [
                { "name": "id", "type": "integer", "width": 4 },
                { "name": "name", "width": 10 }
            ]
        })))
        .expect("build");
        let d = run_detached(node, None, &[]).await.expect("runs");
        assert_eq!(d.rows(), 3);
        let ids: Vec<i64> = d.batches[0]
            .column(0)
            .as_primitive::<Int64Type>()
            .values()
            .to_vec();
        assert_eq!(ids, [1, 2, 10]);
        let names: Vec<Option<&str>> = d.batches[0].column(1).as_string::<i32>().iter().collect();
        assert_eq!(names, [Some("ann"), None, Some("bob")]);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Rejects bad values to the error link and validates config (missing width).
    #[tokio::test]
    async fn rejects_bad_values_and_checks_config() {
        let dir = temp_dir("fixed-bad");
        let path = dir.join("bad.txt");
        std::fs::write(&path, "   1  ok\n  xx bad\n").expect("write");
        let node = FixedFileInput::build(config(json!({
            "file": text(&path),
            "fields": [
                { "name": "id", "type": "integer", "width": 4 },
                { "name": "name", "width": 4 }
            ]
        })))
        .expect("build");
        let d = run_detached_rejecting(node, None, Vec::new(), &[])
            .await
            .expect("runs");
        assert_eq!((d.records_out, d.records_error), (1, 1));
        let _ = std::fs::remove_dir_all(&dir);

        // Missing width is rejected at build time.
        assert!(
            FixedFileInput::build(config(json!({
                "file": "a.txt",
                "fields": [{ "name": "id" }]
            })))
            .is_err()
        );
        assert!(
            serde_json::from_value::<FixedFileInputConfig>(json!({
                "file": "a.txt", "fields": [], "nope": 1
            }))
            .is_err()
        );
    }
}
