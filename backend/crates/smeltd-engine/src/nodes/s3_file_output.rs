//! `s3_file_output`: exports incoming records to a delimited text/CSV file
//! in Amazon S3 (or any S3-compatible object store) and passes records on.
//!
//! ```yaml
//! - id: export_s3
//!   type: s3_file_output
//!   bucket: my-lake
//!   key: out/orders.csv
//!   storage: lake                 # optional: storages/lake.yaml (type: s3)
//!   header: true
//!   compression: gzip
//! ```
//!
//! Specify either `bucket` + `key` or a full `s3://bucket/key` URI in `file`
//! (never both). Delegates to `text_file_output`'s streaming writer over
//! `opendal` S3 VFS.

use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::Diagnostic;

use super::s3_csv_input::resolve_uri;
use super::text_file_output::{
    Compression, LineEnd, OutField, TextFileOutput, TextFileOutputConfig,
};
use crate::pipeline::Node;
use crate::registry::{Category, NodeSpec};

/// Node type marker.
pub struct S3FileOutput;

/// Config of [`S3FileOutput`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct S3FileOutputConfig {
    /// S3 bucket name (used with `key`; mutually exclusive with `file`).
    #[serde(default)]
    pub bucket: Option<String>,
    /// Object key inside `bucket` (used with `bucket`; mutually exclusive with `file`).
    #[serde(default)]
    pub key: Option<String>,
    /// Full `s3://bucket/key` URI (mutually exclusive with `bucket`/`key`).
    #[serde(default)]
    pub file: Option<String>,
    /// Login for S3: the name of a file in `storages/`. Defaults to environment AWS credentials.
    #[serde(default)]
    pub storage: Option<crate::vfs::StorageRef>,
    /// Write field names on the first line (default `true`).
    #[serde(default = "yes")]
    pub header: bool,
    /// Character between values (default `,`). One ASCII character.
    #[serde(default)]
    pub delimiter: Option<String>,
    /// Quote character around values (default `"`). One ASCII character.
    #[serde(default)]
    pub quote: Option<String>,
    /// Quote every value, not only those that need it.
    #[serde(default)]
    pub quote_all: bool,
    /// Text written for missing (null) values.
    #[serde(default)]
    pub null: String,
    /// Line ending (`lf` or `crlf`).
    #[serde(default)]
    pub line_end: LineEnd,
    /// Character set of the output file (default `UTF-8`).
    #[serde(default = "utf8")]
    pub encoding: String,
    /// Compression of the file (`none` or `gzip`).
    #[serde(default)]
    pub compression: Compression,
    /// Fields to write, in order. Leave out for every incoming field.
    #[serde(default)]
    pub fields: Option<Vec<OutField>>,
}

/// Default `true`.
fn yes() -> bool {
    true
}

/// Default character set.
fn utf8() -> String {
    "UTF-8".to_owned()
}

impl NodeSpec for S3FileOutput {
    const TYPE: &'static str = "s3_file_output";
    const CATEGORY: Category = Category::Output;
    const ICON: &'static str = "cloud-upload";
    type Config = S3FileOutputConfig;
    const DESCRIPTION: &'static str = "Exports incoming records to a delimited text/CSV file in Amazon S3 or an S3-compatible object store.";
    const EXAMPLE: &'static str = r#"- id: export_s3
  type: s3_file_output
  bucket: my-lake
  key: out/orders.csv
  header: true
"#;
    const SINGLE_COPY: bool = true;

    /// Normalizes the S3 location and delegates to `TextFileOutput`.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        let file = resolve_uri(config.bucket, config.key, config.file)?;
        TextFileOutput::build(TextFileOutputConfig {
            file,
            storage: config.storage,
            header: config.header,
            delimiter: config.delimiter,
            quote: config.quote,
            quote_all: config.quote_all,
            null: config.null,
            line_end: config.line_end,
            encoding: config.encoding,
            compression: config.compression,
            append: false,
            fields: config.fields,
        })
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::nodes::testing::config;

    /// Validates S3 bucket/key/file resolution and unknown config keys.
    #[test]
    fn checks_config() {
        assert!(S3FileOutput::build(config(json!({ "bucket": "b", "key": "out.csv" }))).is_ok());
        assert!(S3FileOutput::build(config(json!({ "file": "s3://b/out.csv" }))).is_ok());
        for bad in [
            json!({}),
            json!({ "bucket": "b" }),
            json!({ "key": "out.csv" }),
            json!({ "file": "gs://b/out.csv" }),
            json!({ "bucket": "b", "key": "k", "file": "s3://b/k" }),
        ] {
            assert!(S3FileOutput::build(config(bad)).is_err());
        }
        assert!(
            serde_json::from_value::<S3FileOutputConfig>(json!({
                "bucket": "b", "key": "k", "nope": 1
            }))
            .is_err()
        );
    }
}
