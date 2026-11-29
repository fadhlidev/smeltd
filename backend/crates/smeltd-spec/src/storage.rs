//! Storage files: `storages/<name>.yaml`, the login a file node or task
//! uses to reach remote files (`s3://`, `gs://`, `azblob://`, `ftp://`,
//! `sftp://`, `http://`) through `storage: <name>`. Kept out of the pipeline file so
//! every pipeline of a project shares it and secrets stay referenced.
//!
//! ```yaml
//! type: s3
//! region: eu-west-1
//! access_key_id: ${secret:S3_KEY}
//! secret_access_key: ${secret:S3_SECRET}
//! ```
//!
//! This module only reads the file as a mapping; what the keys mean is the
//! engine's to check.

use std::collections::BTreeMap;

use serde_json::Value;
use smeltd_core::Diagnostics;

/// Folder of a project holding the storage files.
pub const DIR: &str = "storages";

/// True when `name` can name a storage file; same rule as connection
/// names, so no name reaches outside the folder.
pub fn is_storage_name(name: &str) -> bool {
    crate::connection::is_connection_name(name)
}

/// Reads a storage file as a mapping of keys to values. Problems carry
/// their line when the YAML tells it.
///
/// # Errors
/// Bad YAML, or a root that isn't a mapping with at least one key.
pub fn parse_storage_file(src: &str) -> Result<BTreeMap<String, Value>, Diagnostics> {
    crate::connection::parse_mapping(src, "storage", "\"type\"")
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    /// Names follow the connection rule.
    #[test]
    fn checks_names() {
        assert!(is_storage_name("lake-1"));
        assert!(!is_storage_name("../x"));
        assert!(!is_storage_name(""));
    }

    /// Values keep their YAML type; empty and bad files are problems.
    #[test]
    fn reads_files() {
        let m = parse_storage_file("type: s3\nregion: eu\nsecret_access_key: ${secret:K}\n")
            .expect("ok");
        assert_eq!(m["type"], json!("s3"));
        assert_eq!(m["secret_access_key"], json!("${secret:K}"));
        let ds = parse_storage_file("").expect_err("empty");
        let s = &ds.first_error().expect("e").summary;
        assert_eq!(s, "The storage file is empty. Give at least \"type\".");
        assert!(parse_storage_file("- 1\n").is_err());
        assert!(parse_storage_file("type: [\n").is_err());
    }
}
