//! Connection files: `connections/<name>.yaml`, the database a node reaches
//! through `connection: <name>`, kept out of the pipeline file so every
//! pipeline of a project shares it and secrets stay referenced, never
//! written.
//!
//! ```yaml
//! type: postgres
//! host: db.internal
//! database: shop
//! user: etl
//! password: ${secret:SHOP_DB}
//! ```
//!
//! This module only reads the file as a mapping; what the keys mean is the
//! engine's to check.

use std::collections::BTreeMap;

use serde_json::Value;
use smeltd_core::{Diagnostic, Diagnostics};

/// Folder of a project holding the connection files.
pub const DIR: &str = "connections";

/// True when `name` can name a connection file: letters, digits, `_` and
/// `-`, not starting with `-`. Anything else (`/`, `..`) could reach a file
/// outside the folder.
pub fn is_connection_name(name: &str) -> bool {
    !name.is_empty()
        && !name.starts_with('-')
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
}

/// Reads a connection file as a mapping of keys to values. Problems carry
/// their line when the YAML tells it.
///
/// # Errors
/// Bad YAML, or a root that isn't a mapping with at least one key.
pub fn parse_connection_file(src: &str) -> Result<BTreeMap<String, Value>, Diagnostics> {
    parse_mapping(src, "connection", "\"type\" and \"database\"")
}

/// Reads a small project file of `what` files (`connection`, `storage`)
/// as a mapping of keys to values; `needed` names the keys an empty file
/// is told to give.
///
/// # Errors
/// Bad YAML, or a root that isn't a mapping with at least one key.
pub(crate) fn parse_mapping(
    src: &str,
    what: &str,
    needed: &str,
) -> Result<BTreeMap<String, Value>, Diagnostics> {
    let value: Option<BTreeMap<String, Value>> =
        serde_saphyr::from_str_with_options(src, crate::load::yaml_options()).map_err(|e| {
            let mut d = crate::load::syntax(&e);
            if d.location.line.is_none() {
                d.summary = format!(
                    "A {what} file must be a mapping of keys to values ({}).",
                    d.summary.trim_end_matches('.')
                );
            }
            Diagnostics::from(d)
        })?;
    match value {
        Some(map) if !map.is_empty() => Ok(map),
        _ => Err(Diagnostics::from(
            Diagnostic::error(format!("The {what} file is empty. Give at least {needed}."))
                .with_detail(format!("empty {what} file")),
        )),
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    /// Names are plain words; path tricks are refused.
    #[test]
    fn checks_names() {
        for ok in ["shop", "shop_db", "shop-2", "S1"] {
            assert!(is_connection_name(ok), "{ok}");
        }
        for bad in ["", "-x", "a/b", "..", "a.b", "a b", "ä"] {
            assert!(!is_connection_name(bad), "{bad}");
        }
    }

    /// Values keep their YAML type, references stay text.
    #[test]
    fn reads_values() {
        let m = parse_connection_file("type: postgres\nport: 5432\npassword: ${secret:P}\n")
            .expect("ok");
        assert_eq!(m["type"], json!("postgres"));
        assert_eq!(m["port"], json!(5432));
        assert_eq!(m["password"], json!("${secret:P}"));
    }

    /// Empty files, lists and bad YAML are problems; syntax errors keep
    /// their line.
    #[test]
    fn rejects_bad_files() {
        for src in ["", "# nothing\n", "{}\n"] {
            let ds = parse_connection_file(src).expect_err("empty");
            assert!(
                ds.first_error().expect("e").summary.contains("is empty"),
                "{src:?}"
            );
        }
        let ds = parse_connection_file("- 1\n").expect_err("list");
        assert!(ds.has_errors());
        let ds = parse_connection_file("type: [1\n").expect_err("syntax");
        let d = ds.first_error().expect("e");
        assert!(d.summary.contains("not valid YAML"), "{}", d.summary);
    }
}
