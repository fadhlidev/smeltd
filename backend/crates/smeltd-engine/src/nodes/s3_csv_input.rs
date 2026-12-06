//! `s3_csv_input`: reads records from a CSV file stored in Amazon S3 (or any
//! S3-compatible object store).
//!
//! ```yaml
//! - id: s3_orders
//!   type: s3_csv_input
//!   bucket: my-lake
//!   key: raw/orders.csv
//!   storage: lake                 # optional: storages/lake.yaml (type: s3)
//!   header: true
//!   fields:
//!     - { name: id, type: integer }
//!     - { name: total, type: number }
//! ```
//!
//! Specify either `bucket` + `key` or a full `s3://bucket/key` URI in `file`
//! (never both). Delegates to `csv_file_input`'s streaming chunked CSV reader
//! over `opendal` S3 VFS, supporting `.gz` and `.zip!` transparently.

use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use super::csv_file_input::{CsvFileInput, CsvFileInputConfig};
use super::file_read::TextField;
use crate::pipeline::Node;
use crate::registry::{Category, NodeSpec};

/// Node type marker.
pub struct S3CsvInput;

/// Config of [`S3CsvInput`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct S3CsvInputConfig {
    /// S3 bucket name (used with `key`; mutually exclusive with `file`).
    #[serde(default)]
    pub bucket: Option<String>,
    /// Object key inside `bucket` (used with `bucket`; mutually exclusive with `file`).
    #[serde(default)]
    pub key: Option<String>,
    /// Full `s3://bucket/key` URI (mutually exclusive with `bucket`/`key`).
    #[serde(default)]
    pub file: Option<String>,
    /// Login for S3: the name of a file in the project's `storages/` folder.
    /// Left out, environment AWS credentials / instance roles are used.
    #[serde(default)]
    pub storage: Option<crate::vfs::StorageRef>,
    /// Whether the first line holds field names (skipped, default `true`).
    #[serde(default = "yes")]
    pub header: bool,
    /// Character between values (one ASCII character, default `,`).
    #[serde(default = "comma")]
    pub delimiter: String,
    /// Quote character around values (one ASCII character, default `"`).
    #[serde(default = "double_quote")]
    pub quote: String,
    /// Fields of every record, in the order their values appear.
    pub fields: Vec<TextField>,
}

/// Default for `header`.
fn yes() -> bool {
    true
}

/// Default delimiter.
fn comma() -> String {
    ",".to_owned()
}

/// Default quote.
fn double_quote() -> String {
    "\"".to_owned()
}

/// Resolves `bucket`/`key` or `file` into a normalized `s3://bucket/key` URI.
pub(crate) fn resolve_uri(
    bucket: Option<String>,
    key: Option<String>,
    file: Option<String>,
) -> Result<String, Diagnostic> {
    match (file, bucket, key) {
        (Some(_), Some(_), _) | (Some(_), _, Some(_)) => Err(Diagnostic::error(
            "Set either \"file\" or \"bucket\" + \"key\", not both.",
        )
        .at_path(KeyPath::root().key("file"))),
        (Some(f), None, None) => {
            if !f.starts_with("s3://") || f.len() <= "s3://".len() {
                return Err(
                    Diagnostic::error("\"file\" must be an \"s3://bucket/key\" URI.")
                        .at_path(KeyPath::root().key("file")),
                );
            }
            Ok(f)
        }
        (None, Some(b), Some(k)) => {
            let b = b.trim().trim_matches('/');
            let k = k.trim().trim_start_matches('/');
            if b.is_empty() {
                return Err(Diagnostic::error("\"bucket\" can't be empty.")
                    .at_path(KeyPath::root().key("bucket")));
            }
            if k.is_empty() {
                return Err(Diagnostic::error("\"key\" can't be empty.")
                    .at_path(KeyPath::root().key("key")));
            }
            Ok(format!("s3://{b}/{k}"))
        }
        (None, Some(_), None) => Err(Diagnostic::error(
            "\"key\" is required when \"bucket\" is set.",
        )
        .at_path(KeyPath::root().key("key"))),
        (None, None, Some(_)) => Err(Diagnostic::error(
            "\"bucket\" is required when \"key\" is set.",
        )
        .at_path(KeyPath::root().key("bucket"))),
        (None, None, None) => Err(Diagnostic::error(
            "Set \"bucket\" and \"key\" (or \"file\": \"s3://...\").",
        )
        .at_path(KeyPath::root().key("bucket"))),
    }
}

impl NodeSpec for S3CsvInput {
    const TYPE: &'static str = "s3_csv_input";
    const CATEGORY: Category = Category::Input;
    const ICON: &'static str = "cloud-download";
    type Config = S3CsvInputConfig;
    const DESCRIPTION: &'static str =
        "Reads records from a CSV file in Amazon S3 or an S3-compatible object store.";
    const EXAMPLE: &'static str = r#"- id: s3_orders
  type: s3_csv_input
  bucket: my-lake
  key: raw/orders.csv
  header: true
  fields:
    - { name: id, type: integer }
    - { name: total, type: number }
"#;

    /// Normalizes the S3 location and delegates to `CsvFileInput`.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        let file = resolve_uri(config.bucket, config.key, config.file)?;
        CsvFileInput::build(CsvFileInputConfig {
            file,
            storage: config.storage,
            header: config.header,
            delimiter: config.delimiter,
            quote: config.quote,
            fields: config.fields,
        })
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::nodes::testing::config;

    /// Normalizes `bucket` + `key` and `s3://` URIs, rejecting invalid combinations.
    #[test]
    fn resolves_s3_uri_and_validates_config() {
        assert_eq!(
            resolve_uri(Some("my-bucket".into()), Some("/a/b.csv".into()), None).expect("uri"),
            "s3://my-bucket/a/b.csv"
        );
        assert_eq!(
            resolve_uri(None, None, Some("s3://b/k.csv".into())).expect("uri"),
            "s3://b/k.csv"
        );
        for cfg in [
            json!({ "fields": [{ "name": "id" }] }),
            json!({ "bucket": "b", "fields": [{ "name": "id" }] }),
            json!({ "key": "k.csv", "fields": [{ "name": "id" }] }),
            json!({ "bucket": " ", "key": "k.csv", "fields": [{ "name": "id" }] }),
            json!({ "bucket": "b", "key": " ", "fields": [{ "name": "id" }] }),
            json!({ "file": "gs://b/k.csv", "fields": [{ "name": "id" }] }),
            json!({ "bucket": "b", "key": "k.csv", "file": "s3://b/k.csv", "fields": [{ "name": "id" }] }),
        ] {
            assert!(S3CsvInput::build(config(cfg)).is_err());
        }
        assert!(
            S3CsvInput::build(config(json!({
                "bucket": "b", "key": "k.csv", "fields": [{ "name": "id", "type": "integer" }]
            })))
            .is_ok()
        );
        assert!(
            serde_json::from_value::<S3CsvInputConfig>(json!({
                "bucket": "b", "key": "k.csv", "fields": [], "nope": 1
            }))
            .is_err()
        );
    }
}
