//! `mail_validator`: validates email addresses per record (local/domain syntax,
//! length bounds, and valid TLD) and appends a boolean flag plus optional error
//! message column.
//!
//! ```yaml
//! - id: check_email
//!   type: mail_validator
//!   field: email
//!   result_field: valid
//! ```

use std::sync::Arc;

use arrow_array::builder::{BooleanBuilder, StringBuilder};
use arrow_array::{ArrayRef, RecordBatch};
use arrow_cast::display::array_value_to_string;
use arrow_schema::{DataType, Field, Schema};
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};

/// Node type marker.
pub struct MailValidatorNode;

/// Config of [`MailValidatorNode`].
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct MailValidatorNodeConfig {
    /// Input column containing email addresses.
    pub field: String,
    /// Output boolean column name (default `"valid"`).
    #[serde(default = "default_result_field")]
    pub result_field: String,
    /// Optional output column receiving a validation error reason.
    #[serde(default)]
    pub error_field: Option<String>,
}

/// Default `result_field`.
fn default_result_field() -> String {
    "valid".to_string()
}

impl NodeSpec for MailValidatorNode {
    const TYPE: &'static str = "mail_validator";
    const CATEGORY: Category = Category::Utility;
    const ICON: &'static str = "mail-check";
    type Config = MailValidatorNodeConfig;
    const DESCRIPTION: &'static str = "Validates email address syntax per record and appends a boolean flag and optional error reason.";
    const EXAMPLE: &'static str = r#"- id: check_email
  type: mail_validator
  field: email
  result_field: valid
"#;

    /// Validates non-blank `field` and `result_field`.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        if config.field.trim().is_empty() {
            return Err(Diagnostic::error("`field` must not be blank.")
                .at_path(KeyPath::root().key("field")));
        }
        if config.result_field.trim().is_empty() {
            return Err(Diagnostic::error("`result_field` must not be blank.")
                .at_path(KeyPath::root().key("result_field")));
        }
        Ok(Box::new(Runner { config }))
    }
}

/// Validates basic RFC-5322 email syntax without network calls.
fn check_email(raw: &str) -> Result<(), &'static str> {
    let s = raw.trim();
    if s.is_empty() || s.len() > 254 {
        return Err("Empty or exceeds 254 characters");
    }
    let Some((local, domain)) = s.split_once('@') else {
        return Err("Missing '@' separator");
    };
    if domain.contains('@') {
        return Err("Multiple '@' characters");
    }
    if local.is_empty()
        || local.len() > 64
        || local.starts_with('.')
        || local.ends_with('.')
        || local.contains("..")
    {
        return Err("Invalid local part");
    }
    if !local
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || b"._%+-".contains(&b))
    {
        return Err("Invalid character in local part");
    }
    let labels: Vec<&str> = domain.split('.').collect();
    if labels.len() < 2 || labels.last().is_none_or(|tld| tld.len() < 2) {
        return Err("Domain must have a valid TLD");
    }
    for label in labels {
        if label.is_empty()
            || label.len() > 63
            || label.starts_with('-')
            || label.ends_with('-')
            || !label
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-')
        {
            return Err("Invalid domain label");
        }
    }
    Ok(())
}

/// Runnable `mail_validator` node.
struct Runner {
    /// Validated config.
    config: MailValidatorNodeConfig,
}

impl Node for Runner {
    /// Validates each row's email address and appends output columns.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            while let Some(batch) = io.input.recv().await {
                if io.env.cancel.is_cancelled() {
                    break;
                }
                let schema = batch.schema();
                let idx = schema.index_of(&self.config.field).map_err(|_| {
                    Diagnostic::error(format!(
                        "Column \"{}\" not found in input.",
                        self.config.field
                    ))
                })?;
                let col = batch.column(idx);
                let mut valid_b = BooleanBuilder::with_capacity(batch.num_rows());
                let mut err_b = StringBuilder::new();

                for row in 0..batch.num_rows() {
                    if col.is_null(row) {
                        valid_b.append_value(false);
                        err_b.append_value("Null email");
                        continue;
                    }
                    let raw = array_value_to_string(col, row).unwrap_or_default();
                    match check_email(&raw) {
                        Ok(()) => {
                            valid_b.append_value(true);
                            err_b.append_null();
                        }
                        Err(reason) => {
                            valid_b.append_value(false);
                            err_b.append_value(reason);
                        }
                    }
                }

                let mut fields: Vec<Arc<Field>> = schema.fields().iter().cloned().collect();
                let mut cols = batch.columns().to_vec();
                fields.push(Arc::new(Field::new(
                    &self.config.result_field,
                    DataType::Boolean,
                    false,
                )));
                cols.push(Arc::new(valid_b.finish()) as ArrayRef);
                if let Some(ef) = &self.config.error_field {
                    fields.push(Arc::new(Field::new(ef, DataType::Utf8, true)));
                    cols.push(Arc::new(err_b.finish()) as ArrayRef);
                }
                let out =
                    RecordBatch::try_new(Arc::new(Schema::new(fields)), cols).map_err(|e| {
                        Diagnostic::error("Failed to build mail_validator batch.")
                            .with_detail(e.to_string())
                    })?;
                if !io.output.send(out).await {
                    break;
                }
            }
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use arrow_array::{Array, BooleanArray, StringArray};
    use serde_json::json;

    use super::*;
    use crate::nodes::testing::{collect, config};

    #[tokio::test]
    async fn validates_email_addresses() {
        let schema = Arc::new(Schema::new(vec![Field::new("email", DataType::Utf8, true)]));
        let batch = RecordBatch::try_new(
            schema,
            vec![Arc::new(StringArray::from(vec![
                Some("alice+tag@example.com"),
                Some("bad-email"),
                Some("a@b"),
                None,
            ]))],
        )
        .expect("batch");

        let cfg: MailValidatorNodeConfig = config(json!({
            "field": "email",
            "result_field": "ok",
            "error_field": "err"
        }));
        let out = collect(MailValidatorNode::build(cfg).expect("build"), vec![batch])
            .await
            .expect("run");
        let ok = out[0]
            .column(1)
            .as_any()
            .downcast_ref::<BooleanArray>()
            .expect("bool");
        let err = out[0]
            .column(2)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("str");
        assert!(ok.value(0));
        assert!(err.is_null(0));
        assert!(!ok.value(1));
        assert!(!ok.value(2));
        assert!(!ok.value(3));
    }
}
