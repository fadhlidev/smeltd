//! `ldif_input`: parses RFC 2849 LDIF (LDAP Data Interchange Format) files
//! including line folding and base64-encoded (`::`) attributes, emitting one
//! record per LDIF entry.
//!
//! ```yaml
//! - id: read_ldif
//!   type: ldif_input
//!   file: data/directory.ldif
//!   fields: [cn, mail, uid]
//! ```

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;

use arrow_array::builder::StringBuilder;
use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use base64::Engine as _;
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};

/// Node type marker.
pub struct LdifInput;

/// Config of [`LdifInput`].
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct LdifInputConfig {
    /// Path to the `.ldif` file (relative to the definition folder).
    pub file: String,
    /// Optional list of attribute names to emit as columns (always includes `dn`).
    /// When empty, all discovered attributes across entries are emitted.
    #[serde(default)]
    pub fields: Vec<String>,
    /// Separator used when an attribute has multiple values (default `";"`).
    #[serde(default = "default_multi_sep")]
    pub multi_valued_separator: String,
}

/// Default `multi_valued_separator: ";"`.
fn default_multi_sep() -> String {
    ";".to_string()
}

impl NodeSpec for LdifInput {
    const TYPE: &'static str = "ldif_input";
    const CATEGORY: Category = Category::Input;
    const ICON: &'static str = "book-user";
    type Config = LdifInputConfig;
    const DESCRIPTION: &'static str = "Parses RFC 2849 LDIF files (including folded lines and base64 attributes) into structured records.";
    const EXAMPLE: &'static str = r#"- id: read_ldif
  type: ldif_input
  file: data/directory.ldif
  fields: [cn, mail, uid]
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

/// Parses RFC 2849 LDIF text into a list of attribute maps (each containing `"dn"`).
fn parse_ldif(text: &str) -> Vec<BTreeMap<String, Vec<String>>> {
    // Unfold continuation lines (lines starting with a single space).
    let mut unfolded: Vec<String> = Vec::new();
    for raw in text.lines() {
        let line = raw.trim_end_matches('\r');
        if let Some(rest) = line.strip_prefix(' ')
            && let Some(prev) = unfolded.last_mut()
        {
            prev.push_str(rest);
            continue;
        }
        unfolded.push(line.to_string());
    }

    let mut entries = Vec::new();
    let mut current: BTreeMap<String, Vec<String>> = BTreeMap::new();

    for line in unfolded {
        if line.starts_with('#') {
            continue;
        }
        if line.trim().is_empty() {
            if !current.is_empty() {
                entries.push(std::mem::take(&mut current));
            }
            continue;
        }
        if let Some((k, rest)) = line.split_once("::") {
            let key = k.trim().to_string();
            let decoded = base64::engine::general_purpose::STANDARD
                .decode(rest.trim())
                .ok()
                .and_then(|b| String::from_utf8(b).ok())
                .unwrap_or_else(|| rest.trim().to_string());
            current.entry(key).or_default().push(decoded);
        } else if let Some((k, v)) = line.split_once(':') {
            let key = k.trim().to_string();
            if key.eq_ignore_ascii_case("version") && current.is_empty() {
                continue;
            }
            current.entry(key).or_default().push(v.trim().to_string());
        }
    }
    if !current.is_empty() {
        entries.push(current);
    }
    entries
}

/// Runnable `ldif_input` node.
struct Runner {
    /// Validated config.
    config: LdifInputConfig,
}

impl Node for Runner {
    /// Parses the LDIF file and emits one record per directory entry.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let path = PathBuf::from(io.vars.place(&self.config.file, None)?.shown());
            let text = std::fs::read_to_string(&path).map_err(|e| {
                Diagnostic::error(format!("Cannot read \"{}\": {e}", path.display()))
            })?;
            let entries = parse_ldif(&text);
            if entries.is_empty() {
                return Ok(());
            }

            let mut col_names: Vec<String> = vec!["dn".to_string()];
            if self.config.fields.is_empty() {
                let mut discovered = std::collections::BTreeSet::new();
                for e in &entries {
                    for k in e.keys() {
                        if k != "dn" {
                            discovered.insert(k.clone());
                        }
                    }
                }
                col_names.extend(discovered);
            } else {
                for f in &self.config.fields {
                    if f != "dn" && !col_names.contains(f) {
                        col_names.push(f.clone());
                    }
                }
            }

            let mut fields = Vec::with_capacity(col_names.len());
            let mut cols: Vec<ArrayRef> = Vec::with_capacity(col_names.len());
            for name in &col_names {
                fields.push(Field::new(name, DataType::Utf8, true));
                let mut b = StringBuilder::new();
                for entry in &entries {
                    match entry.get(name) {
                        Some(vals) if !vals.is_empty() => {
                            b.append_value(vals.join(&self.config.multi_valued_separator));
                        }
                        _ => b.append_null(),
                    }
                }
                cols.push(Arc::new(b.finish()));
            }

            let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), cols).map_err(|e| {
                Diagnostic::error("Failed building LDIF batch.").with_detail(e.to_string())
            })?;
            let _ = io.output.send(batch).await;
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use arrow_array::StringArray;
    use serde_json::json;

    use super::*;
    use crate::nodes::testing::{collect, config};

    #[tokio::test]
    async fn parses_folded_and_base64_ldif_entries() {
        let dir = tempfile::tempdir().expect("tmp");
        let path = dir.path().join("users.ldif");
        // "Alice" in base64 = "QWxpY2U="
        std::fs::write(
            &path,
            "version: 1\n# sample\ndn: uid=alice,\n dc=example,dc=com\ncn:: QWxpY2U=\nmail: a@example.com\nmail: a2@example.com\n",
        )
        .expect("write");

        let cfg: LdifInputConfig = config(json!({
            "file": path.display().to_string(),
            "fields": ["cn", "mail"]
        }));
        let out = collect(LdifInput::build(cfg).expect("build"), vec![])
            .await
            .expect("run");
        assert_eq!(out[0].num_rows(), 1);
        let dn = out[0]
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("str");
        let cn = out[0]
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("str");
        let mail = out[0]
            .column(2)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("str");
        assert_eq!(dn.value(0), "uid=alice,dc=example,dc=com");
        assert_eq!(cn.value(0), "Alice");
        assert_eq!(mail.value(0), "a@example.com;a2@example.com");
    }
}
