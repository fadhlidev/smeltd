//! `properties_output`: writes `(key, value)` records to a `.properties` or
//! `.ini` file, optionally grouped under `[section]` headers.
//!
//! ```yaml
//! - id: write_props
//!   type: properties_output
//!   file: out/app.properties
//!   key_field: key
//!   value_field: value
//! ```

use std::fmt::Write as _;
use std::path::PathBuf;

use arrow_cast::display::array_value_to_string;
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};

/// Node type marker.
pub struct PropertiesOutput;

/// Config of [`PropertiesOutput`].
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct PropertiesOutputConfig {
    /// Output `.properties` / `.ini` file path.
    pub file: String,
    /// Input column holding property keys (default `"key"`).
    #[serde(default = "default_key_field")]
    pub key_field: String,
    /// Input column holding property values (default `"value"`).
    #[serde(default = "default_value_field")]
    pub value_field: String,
    /// Optional input column holding INI section headers.
    #[serde(default)]
    pub section_field: Option<String>,
    /// Optional header comment written at the top of the file.
    #[serde(default)]
    pub comment: Option<String>,
    /// Append to an existing file instead of overwriting (default `false`).
    #[serde(default)]
    pub append: bool,
}

/// Default `key_field`.
fn default_key_field() -> String {
    "key".to_string()
}

/// Default `value_field`.
fn default_value_field() -> String {
    "value".to_string()
}

impl NodeSpec for PropertiesOutput {
    const TYPE: &'static str = "properties_output";
    const CATEGORY: Category = Category::Output;
    const ICON: &'static str = "file-sliders";
    type Config = PropertiesOutputConfig;
    const DESCRIPTION: &'static str =
        "Writes key-value records (with optional INI sections) to a `.properties` or `.ini` file.";
    const EXAMPLE: &'static str = r#"- id: write_props
  type: properties_output
  file: out/app.properties
  key_field: key
  value_field: value
"#;

    /// Validates non-blank `file`, `key_field`, and `value_field`.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        if config.file.trim().is_empty() {
            return Err(
                Diagnostic::error("`file` must not be blank.").at_path(KeyPath::root().key("file"))
            );
        }
        if config.key_field.trim().is_empty() {
            return Err(Diagnostic::error("`key_field` must not be blank.")
                .at_path(KeyPath::root().key("key_field")));
        }
        if config.value_field.trim().is_empty() {
            return Err(Diagnostic::error("`value_field` must not be blank.")
                .at_path(KeyPath::root().key("value_field")));
        }
        Ok(Box::new(Runner { config }))
    }
}

/// Runnable `properties_output` node.
struct Runner {
    /// Validated config.
    config: PropertiesOutputConfig,
}

impl Node for Runner {
    /// Collects incoming batches and writes formatted `.properties` lines to disk.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let path = PathBuf::from(io.vars.place(&self.config.file, None)?.shown());
            if let Some(parent) = path.parent()
                && !parent.as_os_str().is_empty()
            {
                std::fs::create_dir_all(parent).map_err(|e| {
                    Diagnostic::error(format!(
                        "Cannot create directory \"{}\": {e}",
                        parent.display()
                    ))
                })?;
            }

            let mut out = String::new();
            if let Some(comment) = &self.config.comment
                && !self.config.append
            {
                for line in comment.lines() {
                    let _ = writeln!(out, "# {line}");
                }
            }
            let mut last_section: Option<String> = None;

            while let Some(batch) = io.input.recv().await {
                if io.env.cancel.is_cancelled() {
                    break;
                }
                let schema = batch.schema();
                let key_idx = schema.index_of(&self.config.key_field).map_err(|_| {
                    Diagnostic::error(format!(
                        "Column \"{}\" not found in input.",
                        self.config.key_field
                    ))
                })?;
                let val_idx = schema.index_of(&self.config.value_field).map_err(|_| {
                    Diagnostic::error(format!(
                        "Column \"{}\" not found in input.",
                        self.config.value_field
                    ))
                })?;
                let sec_idx = match &self.config.section_field {
                    Some(name) => Some(schema.index_of(name).map_err(|_| {
                        Diagnostic::error(format!("Column \"{name}\" not found in input."))
                    })?),
                    None => None,
                };

                let k_col = batch.column(key_idx);
                let v_col = batch.column(val_idx);
                let s_col = sec_idx.map(|i| batch.column(i));

                for row in 0..batch.num_rows() {
                    if let Some(sc) = s_col
                        && !sc.is_null(row)
                    {
                        let sec = array_value_to_string(sc, row).unwrap_or_default();
                        if !sec.is_empty() && last_section.as_deref() != Some(sec.as_str()) {
                            let _ = writeln!(out, "[{sec}]");
                            last_section = Some(sec);
                        }
                    }
                    let k = if k_col.is_null(row) {
                        String::new()
                    } else {
                        array_value_to_string(k_col, row).unwrap_or_default()
                    };
                    let v = if v_col.is_null(row) {
                        String::new()
                    } else {
                        array_value_to_string(v_col, row).unwrap_or_default()
                    };
                    if !k.is_empty() {
                        let _ = writeln!(out, "{k}={v}");
                    }
                }
                let _ = io.output.send(batch).await;
            }

            use std::io::Write as _;
            let mut f = std::fs::OpenOptions::new()
                .create(true)
                .write(true)
                .append(self.config.append)
                .truncate(!self.config.append)
                .open(&path)
                .map_err(|e| {
                    Diagnostic::error(format!("Cannot open \"{}\": {e}", path.display()))
                })?;
            f.write_all(out.as_bytes()).map_err(|e| {
                Diagnostic::error(format!("Cannot write \"{}\": {e}", path.display()))
            })?;
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{RecordBatch, StringArray};
    use arrow_schema::{DataType, Field, Schema};
    use serde_json::json;

    use super::*;
    use crate::nodes::testing::{collect, config};

    #[tokio::test]
    async fn writes_properties_file_with_sections_and_comment() {
        let dir = tempfile::tempdir().expect("tmp");
        let path = dir.path().join("out.properties");
        let schema = Arc::new(Schema::new(vec![
            Field::new("section", DataType::Utf8, true),
            Field::new("key", DataType::Utf8, false),
            Field::new("value", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec![Some("db"), Some("db")])),
                Arc::new(StringArray::from(vec!["host", "port"])),
                Arc::new(StringArray::from(vec!["localhost", "5432"])),
            ],
        )
        .expect("batch");

        let cfg: PropertiesOutputConfig = config(json!({
            "file": path.display().to_string(),
            "section_field": "section",
            "comment": "Generated by smeltd"
        }));
        collect(PropertiesOutput::build(cfg).expect("build"), vec![batch])
            .await
            .expect("run");
        let written = std::fs::read_to_string(&path).expect("read");
        assert_eq!(
            written,
            "# Generated by smeltd\n[db]\nhost=localhost\nport=5432\n"
        );
    }
}
