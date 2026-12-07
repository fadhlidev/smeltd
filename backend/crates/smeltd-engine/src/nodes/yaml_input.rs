//! `yaml_input`: parses a YAML file and extracts records from either the root
//! sequence/mapping or a nested dot-delimited path.
//!
//! ```yaml
//! - id: read_yaml
//!   type: yaml_input
//!   file: data/users.yaml
//!   root_path: users
//!   fields:
//!     - { name: id, path: id }
//!     - { name: email, path: contact.email }
//! ```

use std::path::PathBuf;
use std::sync::Arc;

use arrow_array::builder::StringBuilder;
use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use schemars::JsonSchema;
use serde::Deserialize;
use serde_json::Value;
use smeltd_core::{Diagnostic, KeyPath};

use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};

/// Node type marker.
pub struct YamlInput;

/// One field to extract from each YAML record.
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct YamlField {
    /// Output column name.
    pub name: String,
    /// Dot-delimited path inside each YAML item (defaults to `name`).
    #[serde(default)]
    pub path: Option<String>,
}

/// Config of [`YamlInput`].
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct YamlInputConfig {
    /// Path to the YAML file (relative to the definition folder).
    pub file: String,
    /// Optional dot-delimited path to the array or object to iterate over.
    #[serde(default)]
    pub root_path: Option<String>,
    /// Fields to extract from each item. When empty, all top-level keys of the first object are used.
    #[serde(default)]
    pub fields: Vec<YamlField>,
}

impl NodeSpec for YamlInput {
    const TYPE: &'static str = "yaml_input";
    const CATEGORY: Category = Category::Input;
    const ICON: &'static str = "file-code";
    type Config = YamlInputConfig;
    const DESCRIPTION: &'static str = "Reads a YAML file, traverses an optional root path, and extracts fields into structured records.";
    const EXAMPLE: &'static str = r#"- id: read_yaml
  type: yaml_input
  file: data/users.yaml
  root_path: users
  fields:
    - { name: id, path: id }
    - { name: email, path: contact.email }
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

/// Navigates a dot-delimited path inside a JSON/YAML [`Value`].
fn resolve_path<'a>(mut val: &'a Value, path: &str) -> Option<&'a Value> {
    for seg in path.split('.').filter(|s| !s.is_empty()) {
        match val {
            Value::Object(map) => val = map.get(seg)?,
            Value::Array(arr) => {
                let idx: usize = seg.parse().ok()?;
                val = arr.get(idx)?;
            }
            _ => return None,
        }
    }
    Some(val)
}

/// Formats a scalar/nested YAML [`Value`] into a text cell (`None` for null).
fn value_to_string(v: &Value) -> Option<String> {
    match v {
        Value::Null => None,
        Value::String(s) => Some(s.clone()),
        Value::Bool(b) => Some(b.to_string()),
        Value::Number(n) => Some(n.to_string()),
        other => Some(other.to_string()),
    }
}

/// Runnable `yaml_input` node.
struct Runner {
    /// Validated config.
    config: YamlInputConfig,
}

impl Node for Runner {
    /// Parses the YAML document and emits extracted records.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let path = PathBuf::from(io.vars.place(&self.config.file, None)?.shown());
            let text = std::fs::read_to_string(&path).map_err(|e| {
                Diagnostic::error(format!("Cannot read \"{}\": {e}", path.display()))
            })?;
            let root: Value = serde_saphyr::from_str(&text).map_err(|e| {
                Diagnostic::error(format!("Invalid YAML in \"{}\": {e}", path.display()))
            })?;

            let target = match &self.config.root_path {
                Some(p) if !p.trim().is_empty() => resolve_path(&root, p)
                    .ok_or_else(|| Diagnostic::error(format!("YAML path \"{p}\" not found.")))?,
                _ => &root,
            };

            let items: Vec<&Value> = match target {
                Value::Array(arr) => arr.iter().collect(),
                other => vec![other],
            };
            if items.is_empty() {
                return Ok(());
            }

            let specs: Vec<(String, String)> = if self.config.fields.is_empty() {
                items[0]
                    .as_object()
                    .map(|m| m.keys().map(|k| (k.clone(), k.clone())).collect())
                    .unwrap_or_else(|| vec![("value".to_string(), String::new())])
            } else {
                self.config
                    .fields
                    .iter()
                    .map(|f| {
                        (
                            f.name.clone(),
                            f.path.clone().unwrap_or_else(|| f.name.clone()),
                        )
                    })
                    .collect()
            };

            let mut fields = Vec::with_capacity(specs.len());
            let mut cols: Vec<ArrayRef> = Vec::with_capacity(specs.len());

            for (name, p) in &specs {
                fields.push(Field::new(name, DataType::Utf8, true));
                let mut b = StringBuilder::new();
                for item in &items {
                    let cell = if p.is_empty() {
                        value_to_string(item)
                    } else {
                        resolve_path(item, p).and_then(value_to_string)
                    };
                    b.append_option(cell.as_deref());
                }
                cols.push(Arc::new(b.finish()));
            }

            let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), cols).map_err(|e| {
                Diagnostic::error("Failed to build YAML batch.").with_detail(e.to_string())
            })?;
            let _ = io.output.send(batch).await;
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::nodes::testing::{collect, config};
    use arrow_array::StringArray;
    use serde_json::json;

    #[tokio::test]
    async fn extracts_nested_yaml_records() {
        let dir = tempfile::tempdir().expect("tmp");
        let file = dir.path().join("users.yaml");
        std::fs::write(
            &file,
            "users:\n  - id: 1\n    contact:\n      email: a@example.com\n  - id: 2\n    contact:\n      email: b@example.com\n",
        )
        .expect("write");

        let cfg: YamlInputConfig = config(json!({
            "file": file.display().to_string(),
            "root_path": "users",
            "fields": [
                { "name": "id", "path": "id" },
                { "name": "email", "path": "contact.email" }
            ]
        }));
        let out = collect(YamlInput::build(cfg).expect("build"), vec![])
            .await
            .expect("run");
        assert_eq!(out[0].num_rows(), 2);
        let emails = out[0]
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("str");
        assert_eq!(emails.value(0), "a@example.com");
        assert_eq!(emails.value(1), "b@example.com");
    }
}
