//! `generate_random_credit_card_numbers`: generates synthetic, Luhn-10 valid
//! credit card numbers for testing and QA pipelines.
//!
//! ```yaml
//! - id: cards
//!   type: generate_random_credit_card_numbers
//!   cards:
//!     - { card_type: visa, count: 5 }
//!     - { card_type: mastercard, count: 5 }
//! ```

use std::sync::Arc;

use arrow_array::builder::{Int64Builder, StringBuilder};
use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};
use uuid::Uuid;

use crate::pipeline::{BATCH_ROWS, Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};

/// Node type marker.
pub struct GenerateRandomCreditCardNumbers;

/// Supported synthetic card network prefixes and default lengths.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum CardNetwork {
    /// Visa (`4...`, 16 digits).
    Visa,
    /// Mastercard (`51..55...`, 16 digits).
    Mastercard,
    /// American Express (`34...` / `37...`, 15 digits).
    Amex,
    /// Discover (`6011...`, 16 digits).
    Discover,
    /// JCB (`3528...`, 16 digits).
    Jcb,
    /// Diners Club (`300...`, 14 digits).
    Diners,
}

impl CardNetwork {
    /// Canonical lowercase name emitted in `type_field`.
    fn as_str(self) -> &'static str {
        match self {
            Self::Visa => "visa",
            Self::Mastercard => "mastercard",
            Self::Amex => "amex",
            Self::Discover => "discover",
            Self::Jcb => "jcb",
            Self::Diners => "diners",
        }
    }

    /// Issuer prefix digits and standard card length.
    fn prefix_and_len(self) -> (&'static str, usize) {
        match self {
            Self::Visa => ("4", 16),
            Self::Mastercard => ("54", 16),
            Self::Amex => ("37", 15),
            Self::Discover => ("6011", 16),
            Self::Jcb => ("3528", 16),
            Self::Diners => ("300", 14),
        }
    }
}

/// One card generation specification.
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct CardSpec {
    /// Card network to synthesize.
    pub card_type: CardNetwork,
    /// Number of synthetic cards to generate.
    pub count: usize,
    /// Optional explicit digit length (defaults to the network's standard length).
    #[serde(default)]
    pub length: Option<usize>,
}

/// Config of [`GenerateRandomCreditCardNumbers`].
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct GenerateRandomCreditCardNumbersConfig {
    /// Card network counts to emit.
    pub cards: Vec<CardSpec>,
    /// Output column name for the card number (default `"card_number"`).
    #[serde(default = "default_number_field")]
    pub number_field: String,
    /// Output column name for the card network (default `"card_type"`).
    #[serde(default = "default_type_field")]
    pub type_field: String,
    /// Output column name for the digit length (default `"card_length"`).
    #[serde(default = "default_length_field")]
    pub length_field: String,
    /// Optional PRNG seed for deterministic test data.
    #[serde(default)]
    pub seed: Option<u64>,
}

/// Default `number_field`.
fn default_number_field() -> String {
    "card_number".to_string()
}

/// Default `type_field`.
fn default_type_field() -> String {
    "card_type".to_string()
}

/// Default `length_field`.
fn default_length_field() -> String {
    "card_length".to_string()
}

impl NodeSpec for GenerateRandomCreditCardNumbers {
    const TYPE: &'static str = "generate_random_credit_card_numbers";
    const CATEGORY: Category = Category::Input;
    const ICON: &'static str = "credit-card";
    type Config = GenerateRandomCreditCardNumbersConfig;
    const DESCRIPTION: &'static str =
        "Generates synthetic, Luhn-10 valid credit card numbers for testing and QA pipelines.";
    const EXAMPLE: &'static str = r#"- id: test_cards
  type: generate_random_credit_card_numbers
  cards:
    - { card_type: visa, count: 5 }
    - { card_type: mastercard, count: 5 }
"#;

    /// Validates card specs and output field names.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        if config.cards.is_empty() {
            return Err(
                Diagnostic::error("`cards` must contain at least one card spec.")
                    .at_path(KeyPath::root().key("cards")),
            );
        }
        for (i, c) in config.cards.iter().enumerate() {
            let (prefix, default_len) = c.card_type.prefix_and_len();
            let len = c.length.unwrap_or(default_len);
            if len <= prefix.len() + 1 || len > 19 {
                return Err(Diagnostic::error(format!(
                    "Card length {len} is out of valid range ({}..=19).",
                    prefix.len() + 2
                ))
                .at_path(KeyPath::root().key("cards").index(i).key("length")));
            }
        }
        Ok(Box::new(Runner { config }))
    }
}

/// Computes the Luhn-10 check digit for a partial numeric string (without check digit).
fn luhn_check_digit(partial: &str) -> u8 {
    let mut sum = 0u32;
    for (i, ch) in partial.bytes().rev().enumerate() {
        let mut d = u32::from(ch - b'0');
        if i % 2 == 0 {
            d *= 2;
            if d > 9 {
                d -= 9;
            }
        }
        sum += d;
    }
    ((10 - (sum % 10)) % 10) as u8
}

/// Generates one Luhn-10 valid card number using `state` as splitmix64 PRNG state.
fn next_card(prefix: &str, length: usize, state: &mut u64) -> String {
    let mut digits = String::with_capacity(length);
    digits.push_str(prefix);
    while digits.len() + 1 < length {
        *state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = *state;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        let d = ((z ^ (z >> 31)) % 10) as u8;
        digits.push((b'0' + d) as char);
    }
    let check = luhn_check_digit(&digits);
    digits.push((b'0' + check) as char);
    digits
}

/// Runnable `generate_random_credit_card_numbers` node.
struct Runner {
    /// Validated config.
    config: GenerateRandomCreditCardNumbersConfig,
}

impl Node for Runner {
    /// Generates and emits all requested synthetic card numbers in batches.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let mut rng = self.config.seed.unwrap_or_else(|| {
                let b = *Uuid::now_v7().as_bytes();
                u64::from_le_bytes(b[0..8].try_into().unwrap_or([7; 8]))
            });
            let schema = Arc::new(Schema::new(vec![
                Field::new(&self.config.number_field, DataType::Utf8, false),
                Field::new(&self.config.type_field, DataType::Utf8, false),
                Field::new(&self.config.length_field, DataType::Int64, false),
            ]));

            let mut nums = StringBuilder::new();
            let mut types = StringBuilder::new();
            let mut lens = Int64Builder::new();
            let mut buffered = 0usize;

            for spec in &self.config.cards {
                let (prefix, default_len) = spec.card_type.prefix_and_len();
                let len = spec.length.unwrap_or(default_len);
                for _ in 0..spec.count {
                    if io.env.cancel.is_cancelled() {
                        return Ok(());
                    }
                    nums.append_value(next_card(prefix, len, &mut rng));
                    types.append_value(spec.card_type.as_str());
                    lens.append_value(len as i64);
                    buffered += 1;

                    if buffered >= BATCH_ROWS {
                        let batch = RecordBatch::try_new(
                            Arc::clone(&schema),
                            vec![
                                Arc::new(nums.finish()) as ArrayRef,
                                Arc::new(types.finish()) as ArrayRef,
                                Arc::new(lens.finish()) as ArrayRef,
                            ],
                        )
                        .map_err(|e| {
                            Diagnostic::error("Failed to build card batch.")
                                .with_detail(e.to_string())
                        })?;
                        if !io.output.send(batch).await {
                            return Ok(());
                        }
                        buffered = 0;
                    }
                }
            }

            if buffered > 0 {
                let batch = RecordBatch::try_new(
                    schema,
                    vec![
                        Arc::new(nums.finish()) as ArrayRef,
                        Arc::new(types.finish()) as ArrayRef,
                        Arc::new(lens.finish()) as ArrayRef,
                    ],
                )
                .map_err(|e| {
                    Diagnostic::error("Failed to build card batch.").with_detail(e.to_string())
                })?;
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
    use arrow_array::{Array, StringArray};
    use serde_json::json;

    /// Verifies standard Luhn-10 checksum.
    fn is_luhn_valid(number: &str) -> bool {
        let mut sum = 0u32;
        for (i, ch) in number.bytes().rev().enumerate() {
            if !ch.is_ascii_digit() {
                return false;
            }
            let mut d = u32::from(ch - b'0');
            if i % 2 == 1 {
                d *= 2;
                if d > 9 {
                    d -= 9;
                }
            }
            sum += d;
        }
        sum.is_multiple_of(10)
    }

    #[tokio::test]
    async fn generated_cards_pass_luhn10_for_all_networks() {
        let cfg: GenerateRandomCreditCardNumbersConfig = config(json!({
            "seed": 99,
            "cards": [
                { "card_type": "visa", "count": 3 },
                { "card_type": "mastercard", "count": 2 },
                { "card_type": "amex", "count": 2 },
                { "card_type": "discover", "count": 1 }
            ]
        }));
        let batches = collect(
            GenerateRandomCreditCardNumbers::build(cfg).expect("build"),
            vec![],
        )
        .await
        .expect("run");
        assert_eq!(batches.len(), 1);
        let nums = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("str");
        assert_eq!(nums.len(), 8);
        for i in 0..nums.len() {
            let num = nums.value(i);
            assert!(is_luhn_valid(num), "card {num} failed Luhn-10");
        }
        assert!(nums.value(0).starts_with('4'));
        assert_eq!(nums.value(5).len(), 15);
    }

    #[test]
    fn rejects_empty_cards_or_bad_length() {
        let empty: GenerateRandomCreditCardNumbersConfig = config(json!({ "cards": [] }));
        assert!(GenerateRandomCreditCardNumbers::build(empty).is_err());

        let bad_len: GenerateRandomCreditCardNumbersConfig = config(json!({
            "cards": [{ "card_type": "visa", "count": 1, "length": 2 }]
        }));
        assert!(GenerateRandomCreditCardNumbers::build(bad_len).is_err());
    }
}
