//! `credit_card_validator`: validates credit card numbers using Luhn-10 and
//! identifies the card network (`visa`, `mastercard`, `amex`, `discover`,
//! `jcb`, `diners`, or `unknown`).
//!
//! ```yaml
//! - id: check_card
//!   type: credit_card_validator
//!   field: card_number
//!   result_field: valid
//!   card_type_field: card_type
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
pub struct CreditCardValidator;

/// Config of [`CreditCardValidator`].
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct CreditCardValidatorConfig {
    /// Input column containing candidate credit card numbers.
    pub field: String,
    /// Output boolean column name (default `"valid"`).
    #[serde(default = "default_result_field")]
    pub result_field: String,
    /// Optional output column receiving the detected card network name.
    #[serde(default)]
    pub card_type_field: Option<String>,
    /// Optional output column receiving a reason when invalid.
    #[serde(default)]
    pub not_valid_msg_field: Option<String>,
    /// Strip spaces and hyphens before validating (default `true`).
    #[serde(default = "default_only_digits")]
    pub only_digits: bool,
}

/// Default `result_field`.
fn default_result_field() -> String {
    "valid".to_string()
}

/// Default `only_digits: true`.
fn default_only_digits() -> bool {
    true
}

impl NodeSpec for CreditCardValidator {
    const TYPE: &'static str = "credit_card_validator";
    const CATEGORY: Category = Category::Utility;
    const ICON: &'static str = "shield-check";
    type Config = CreditCardValidatorConfig;
    const DESCRIPTION: &'static str = "Validates credit card numbers with Luhn-10 and detects the card vendor (Visa, Mastercard, Amex, Discover, JCB, Diners).";
    const EXAMPLE: &'static str = r#"- id: check_card
  type: credit_card_validator
  field: card_number
  result_field: valid
  card_type_field: card_type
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

/// Validates Luhn-10 checksum and returns `(is_valid, vendor, error_msg)`.
fn validate_card(
    raw: &str,
    strip_non_digits: bool,
) -> (bool, Option<&'static str>, Option<&'static str>) {
    let digits: String = if strip_non_digits {
        raw.chars().filter(char::is_ascii_digit).collect()
    } else {
        raw.trim().to_string()
    };
    if digits.len() < 13 || digits.len() > 19 || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return (
            false,
            None,
            Some("Invalid card length or non-digit characters"),
        );
    }
    let mut sum = 0u32;
    for (i, b) in digits.bytes().rev().enumerate() {
        let mut d = u32::from(b - b'0');
        if i % 2 == 1 {
            d *= 2;
            if d > 9 {
                d -= 9;
            }
        }
        sum += d;
    }
    if !sum.is_multiple_of(10) {
        return (false, None, Some("Luhn-10 check failed"));
    }

    let vendor = if digits.starts_with('4') {
        "visa"
    } else if digits.starts_with("34") || digits.starts_with("37") {
        "amex"
    } else if (51..=55).any(|p| digits.starts_with(&p.to_string()))
        || digits
            .get(0..4)
            .and_then(|s| s.parse::<u16>().ok())
            .is_some_and(|n| (2221..=2720).contains(&n))
    {
        "mastercard"
    } else if digits.starts_with("6011") || digits.starts_with("65") {
        "discover"
    } else if digits
        .get(0..4)
        .and_then(|s| s.parse::<u16>().ok())
        .is_some_and(|n| (3528..=3589).contains(&n))
    {
        "jcb"
    } else if digits.starts_with("300")
        || digits.starts_with("305")
        || digits.starts_with("36")
        || digits.starts_with("38")
    {
        "diners"
    } else {
        "unknown"
    };
    (true, Some(vendor), None)
}

/// Runnable `credit_card_validator` node.
struct Runner {
    /// Validated config.
    config: CreditCardValidatorConfig,
}

impl Node for Runner {
    /// Validates each row's card number and appends configured output columns.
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
                let mut type_b = StringBuilder::new();
                let mut msg_b = StringBuilder::new();

                for row in 0..batch.num_rows() {
                    if col.is_null(row) {
                        valid_b.append_value(false);
                        type_b.append_null();
                        msg_b.append_value("Null card number");
                        continue;
                    }
                    let raw = array_value_to_string(col, row).unwrap_or_default();
                    let (ok, vendor, err) = validate_card(&raw, self.config.only_digits);
                    valid_b.append_value(ok);
                    type_b.append_option(vendor);
                    msg_b.append_option(err);
                }

                let mut fields: Vec<Arc<Field>> = schema.fields().iter().cloned().collect();
                let mut cols = batch.columns().to_vec();
                fields.push(Arc::new(Field::new(
                    &self.config.result_field,
                    DataType::Boolean,
                    false,
                )));
                cols.push(Arc::new(valid_b.finish()) as ArrayRef);
                if let Some(ct) = &self.config.card_type_field {
                    fields.push(Arc::new(Field::new(ct, DataType::Utf8, true)));
                    cols.push(Arc::new(type_b.finish()) as ArrayRef);
                }
                if let Some(msg) = &self.config.not_valid_msg_field {
                    fields.push(Arc::new(Field::new(msg, DataType::Utf8, true)));
                    cols.push(Arc::new(msg_b.finish()) as ArrayRef);
                }
                let out =
                    RecordBatch::try_new(Arc::new(Schema::new(fields)), cols).map_err(|e| {
                        Diagnostic::error("Failed to build credit_card_validator batch.")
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
    async fn validates_luhn_and_detects_vendor() {
        let schema = Arc::new(Schema::new(vec![Field::new("cc", DataType::Utf8, true)]));
        let batch = RecordBatch::try_new(
            schema,
            vec![Arc::new(StringArray::from(vec![
                Some("4532-0151-1283-0366"),
                Some("4532-0151-1283-0367"),
                None,
            ]))],
        )
        .expect("batch");

        let cfg: CreditCardValidatorConfig = config(json!({
            "field": "cc",
            "result_field": "ok",
            "card_type_field": "vendor"
        }));
        let out = collect(CreditCardValidator::build(cfg).expect("build"), vec![batch])
            .await
            .expect("run");
        let ok = out[0]
            .column(1)
            .as_any()
            .downcast_ref::<BooleanArray>()
            .expect("bool");
        let vendor = out[0]
            .column(2)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("str");
        assert!(ok.value(0));
        assert_eq!(vendor.value(0), "visa");
        assert!(!ok.value(1));
        assert!(vendor.is_null(1));
        assert!(!ok.value(2));
    }
}
