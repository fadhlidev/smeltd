//! `property_input`: reads `.properties` or `.ini` files (`key=value` / `key: value`,
//! optional `[section]` headers, `#`/`!` comments) into `(key, value)` records.
//!
//! ```yaml
//! - id: read_props
//!   type: property_input
//!   file: config/app.properties
//! ```

use std::path::PathBuf;
use std::sync::Arc;

use arrow_array::builder::StringBuilder;
use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};

/// Node type marker.
pub struct PropertyInput;

/// Config of [`PropertyInput`].
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct PropertyInputConfig {
    /// Path to the `.properties` or `.ini` file (relative to the definition folder).
    pub file: String,
    /// Output column name for property keys (default `"key"`).
    #[serde(default = "default_key_field")]
    pub key_field: String,
    /// Output column name for property values (default `"value"`).
    #[serde(default = "default_value_field")]
    pub value_field: String,
    /// Optional output column name for INI `[section]` headers.
    #[serde(default)]
    pub section_field: Option<String>,
}

/// Default `key_field`.
fn default_key_field() -> String {
    "key".to_string()
}

/// Default `value_field`.
fn default_value_field() -> String {
    "value".to_string()
}

impl NodeSpec for PropertyInput {
    const TYPE: &'static str = "property_input";
    const CATEGORY: Category = Category::Input;
    const ICON: &'static str = "file-sliders";
    type Config = PropertyInputConfig;
    const DESCRIPTION: &'static str =
        "Reads key-value pairs from a `.properties` or `.ini` file and emits one record per entry.";
    const EXAMPLE: &'static str = r#"- id: read_props
  type: property_input
  file: config/app.properties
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

/// Parses `.properties` / `.ini` text into `(section, key, value)` tuples.
fn parse_properties(text: &str) -> Vec<(Option<String>, String, String)> {
    let mut out = Vec::new();
    let mut section: Option<String> = None;

    for raw_line in text.lines() {
        let line = raw_line.trim();
        if line.is_empty()
            || line.starts_with('#')
            || line.starts_with('!')
            || line.starts_with(';')
        {
            continue;
        }
        if line.starts_with('[') && line.ends_with(']') && line.len() >= 2 {
            section = Some(line[1..line.len() - 1].trim().to_string());
            continue;
        }
        let sep_idx = line.find(['=', ':']);
        if let Some(idx) = sep_idx {
            let key = line[..idx].trim().to_string();
            let val = line[idx + 1..].trim().to_string();
            if !key.is_empty() {
                out.push((section.clone(), key, val));
            }
        }
    }
    out
}

/// Runnable `property_input` node.
struct Runner {
    /// Validated config.
    config: PropertyInputConfig,
}

impl Node for Runner {
    /// Reads the properties file and emits one batch of key-value records.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let path = PathBuf::from(io.vars.place(&self.config.file, None)?.shown());
            let text = std::fs::read_to_string(&path).map_err(|e| {
                Diagnostic::error(format!("Cannot read \"{}\": {e}", path.display()))
            })?;
            let entries = parse_properties(&text);

            let mut fields = vec![
                Field::new(&self.config.key_field, DataType::Utf8, false),
                Field::new(&self.config.value_field, DataType::Utf8, false),
            ];
            let mut keys = StringBuilder::new();
            let mut vals = StringBuilder::new();
            let mut secs = StringBuilder::new();

            for (sec, k, v) in &entries {
                keys.append_value(k);
                vals.append_value(v);
                secs.append_option(sec.as_deref());
            }

            let mut cols: Vec<ArrayRef> = vec![Arc::new(keys.finish()), Arc::new(vals.finish())];
            if let Some(sec_col) = &self.config.section_field {
                fields.push(Field::new(sec_col, DataType::Utf8, true));
                cols.push(Arc::new(secs.finish()));
            }

            let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), cols).map_err(|e| {
                Diagnostic::error("Failed to build properties batch.").with_detail(e.to_string())
            })?;
            if batch.num_rows() > 0 {
                let _ = io.output.send(batch).await;
            }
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
    async fn parses_properties_and_ini_sections() {
        let dir = tempfile::tempdir().expect("tmp");
        let file = dir.path().join("app.properties");
        std::fs::write(
            &file,
            "# comment\n[db]\nhost = localhost\nport: 5432\n! ignored\n",
        )
        .expect("write");

        let cfg: PropertyInputConfig = config(json!({
            "file": file.display().to_string(),
            "section_field": "section"
        }));
        let out = collect(PropertyInput::build(cfg).expect("build"), vec![])
            .await
            .expect("run");
        assert_eq!(out[0].num_rows(), 2);
        let keys = out[0]
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("keys");
        let vals = out[0]
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("vals");
        let secs = out[0]
            .column(2)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("secs");
        assert_eq!(keys.value(0), "host");
        assert_eq!(vals.value(0), "localhost");
        assert_eq!(secs.value(0), "db");
        assert_eq!(keys.value(1), "port");
        assert_eq!(vals.value(1), "5432");
    }
}
