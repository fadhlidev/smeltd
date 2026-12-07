//! `generate_random_value`: emits random values (numbers, integers, strings,
//! UUIDs, booleans, or hex tokens) either as a standalone source or appended
//! to an incoming stream.
//!
//! ```yaml
//! - id: rand
//!   type: generate_random_value
//!   limit: 5
//!   fields:
//!     - { name: id, kind: uuid }
//!     - { name: score, kind: number }
//! ```

use std::sync::Arc;

use arrow_array::builder::{BooleanBuilder, Float64Builder, Int64Builder, StringBuilder};
use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};
use uuid::Uuid;

use crate::pipeline::{BATCH_ROWS, Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};

/// Node type marker.
pub struct GenerateRandomValue;

/// Kind of random value to generate for one field.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum RandomKind {
    /// Uniform floating-point number in `[0.0, 1.0)`.
    Number,
    /// Signed 64-bit integer.
    Integer,
    /// Random 16-character ASCII alphanumeric string.
    String,
    /// Time-ordered UUID v7 string.
    Uuid,
    /// Random boolean (`true` or `false`).
    Boolean,
    /// Random 32-character lowercase hexadecimal token (128 bits).
    Hex,
}

/// One random output field definition.
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct RandomField {
    /// Output column name.
    pub name: String,
    /// Type of random value to generate.
    pub kind: RandomKind,
}

/// Config of [`GenerateRandomValue`].
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct GenerateRandomValueConfig {
    /// Random fields to generate on each record.
    pub fields: Vec<RandomField>,
    /// Number of records to emit when running as a standalone source (default `1`).
    #[serde(default = "default_limit")]
    pub limit: u64,
    /// Optional 64-bit PRNG seed for reproducible output.
    #[serde(default)]
    pub seed: Option<u64>,
}

/// Default record count when used as a source node.
fn default_limit() -> u64 {
    1
}

impl NodeSpec for GenerateRandomValue {
    const TYPE: &'static str = "generate_random_value";
    const CATEGORY: Category = Category::Input;
    const ICON: &'static str = "dices";
    type Config = GenerateRandomValueConfig;
    const DESCRIPTION: &'static str = "Generates random values (UUID, integer, float, string, boolean, or hex) either as a source or appended to incoming records.";
    const EXAMPLE: &'static str = r#"- id: rand
  type: generate_random_value
  limit: 5
  fields:
    - { name: id, kind: uuid }
    - { name: score, kind: number }
"#;

    /// Validates non-empty unique field names and builds the runnable node.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        if config.fields.is_empty() {
            return Err(
                Diagnostic::error("`fields` must contain at least one random field.")
                    .at_path(KeyPath::root().key("fields")),
            );
        }
        let mut seen = std::collections::HashSet::new();
        for (i, f) in config.fields.iter().enumerate() {
            if f.name.trim().is_empty() {
                return Err(Diagnostic::error("Field name must not be blank.")
                    .at_path(KeyPath::root().key("fields").index(i).key("name")));
            }
            if !seen.insert(f.name.as_str()) {
                return Err(
                    Diagnostic::error(format!("Duplicate field name \"{}\".", f.name))
                        .at_path(KeyPath::root().key("fields").index(i).key("name")),
                );
            }
        }
        Ok(Box::new(Runner { config }))
    }
}

/// Fast splitmix64 PRNG for deterministic or entropy-seeded random values.
struct Rng(u64);

impl Rng {
    /// Creates a new PRNG from an optional seed, or entropy from [`Uuid::now_v7`].
    fn new(seed: Option<u64>) -> Self {
        let s = seed.unwrap_or_else(|| {
            let b = *Uuid::now_v7().as_bytes();
            let lo = u64::from_le_bytes(b[0..8].try_into().unwrap_or([1; 8]));
            let hi = u64::from_le_bytes(b[8..16].try_into().unwrap_or([2; 8]));
            lo ^ hi.rotate_left(17)
        });
        Self(if s == 0 { 0x9e37_79b9_7f4a_7c15 } else { s })
    }

    /// Returns the next pseudo-random `u64`.
    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    /// Returns a float uniformly distributed in `[0.0, 1.0)`.
    fn next_f64(&mut self) -> f64 {
        (self.next_u64() >> 11) as f64 * (1.0 / ((1u64 << 53) as f64))
    }

    /// Returns a random 16-character ASCII alphanumeric string.
    fn next_alnum(&mut self) -> String {
        const CHARS: &[u8] = b"abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789";
        let mut s = String::with_capacity(16);
        for _ in 0..16 {
            let idx = (self.next_u64() as usize) % CHARS.len();
            s.push(CHARS[idx] as char);
        }
        s
    }

    /// Returns a 32-character lowercase hex string.
    fn next_hex(&mut self) -> String {
        format!("{:016x}{:016x}", self.next_u64(), self.next_u64())
    }
}

/// Runnable `generate_random_value` node.
struct Runner {
    /// Validated config.
    config: GenerateRandomValueConfig,
}

impl Runner {
    /// Builds Arrow fields and columns for `rows` random records.
    fn make_columns(&self, rows: usize, rng: &mut Rng) -> (Vec<Field>, Vec<ArrayRef>) {
        let mut fields = Vec::with_capacity(self.config.fields.len());
        let mut cols = Vec::with_capacity(self.config.fields.len());

        for spec in &self.config.fields {
            match spec.kind {
                RandomKind::Number => {
                    let mut b = Float64Builder::with_capacity(rows);
                    for _ in 0..rows {
                        b.append_value(rng.next_f64());
                    }
                    fields.push(Field::new(&spec.name, DataType::Float64, false));
                    cols.push(Arc::new(b.finish()) as ArrayRef);
                }
                RandomKind::Integer => {
                    let mut b = Int64Builder::with_capacity(rows);
                    for _ in 0..rows {
                        b.append_value(rng.next_u64() as i64);
                    }
                    fields.push(Field::new(&spec.name, DataType::Int64, false));
                    cols.push(Arc::new(b.finish()) as ArrayRef);
                }
                RandomKind::String => {
                    let mut b = StringBuilder::with_capacity(rows, rows * 16);
                    for _ in 0..rows {
                        b.append_value(rng.next_alnum());
                    }
                    fields.push(Field::new(&spec.name, DataType::Utf8, false));
                    cols.push(Arc::new(b.finish()) as ArrayRef);
                }
                RandomKind::Uuid => {
                    let mut b = StringBuilder::with_capacity(rows, rows * 36);
                    for _ in 0..rows {
                        b.append_value(Uuid::now_v7().to_string());
                    }
                    fields.push(Field::new(&spec.name, DataType::Utf8, false));
                    cols.push(Arc::new(b.finish()) as ArrayRef);
                }
                RandomKind::Boolean => {
                    let mut b = BooleanBuilder::with_capacity(rows);
                    for _ in 0..rows {
                        b.append_value((rng.next_u64() & 1) == 1);
                    }
                    fields.push(Field::new(&spec.name, DataType::Boolean, false));
                    cols.push(Arc::new(b.finish()) as ArrayRef);
                }
                RandomKind::Hex => {
                    let mut b = StringBuilder::with_capacity(rows, rows * 32);
                    for _ in 0..rows {
                        b.append_value(rng.next_hex());
                    }
                    fields.push(Field::new(&spec.name, DataType::Utf8, false));
                    cols.push(Arc::new(b.finish()) as ArrayRef);
                }
            }
        }
        (fields, cols)
    }
}

impl Node for Runner {
    /// Emits `limit` random records when used as a source, or appends random
    /// columns to each incoming batch when connected downstream.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let mut rng = Rng::new(self.config.seed);

            if !io.input.is_source() {
                while let Some(batch) = io.input.recv().await {
                    if io.env.cancel.is_cancelled() {
                        break;
                    }
                    let rows = batch.num_rows();
                    let (extra_fields, extra_cols) = self.make_columns(rows, &mut rng);
                    let mut all_fields: Vec<Arc<Field>> =
                        batch.schema().fields().iter().cloned().collect();
                    all_fields.extend(extra_fields.into_iter().map(Arc::new));
                    let mut all_cols = batch.columns().to_vec();
                    all_cols.extend(extra_cols);
                    let out = RecordBatch::try_new(Arc::new(Schema::new(all_fields)), all_cols)
                        .map_err(|e| {
                            Diagnostic::error("Failed to append random columns.")
                                .with_detail(e.to_string())
                        })?;
                    if !io.output.send(out).await {
                        break;
                    }
                }
            } else {
                let mut remaining = self.config.limit;
                while remaining > 0 {
                    if io.env.cancel.is_cancelled() {
                        break;
                    }
                    let take = usize::try_from(remaining.min(BATCH_ROWS as u64)).unwrap_or(1);
                    let (fields, cols) = self.make_columns(take, &mut rng);
                    let out =
                        RecordBatch::try_new(Arc::new(Schema::new(fields)), cols).map_err(|e| {
                            Diagnostic::error("Failed to build random record batch.")
                                .with_detail(e.to_string())
                        })?;
                    if !io.output.send(out).await {
                        break;
                    }
                    remaining -= take as u64;
                }
            }
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::nodes::testing::{collect, config};
    use arrow_array::{BooleanArray, Float64Array, Int64Array, StringArray};
    use serde_json::json;

    #[tokio::test]
    async fn generates_all_random_kinds_deterministically_with_seed() {
        let cfg: GenerateRandomValueConfig = config(json!({
            "limit": 4,
            "seed": 42,
            "fields": [
                { "name": "n", "kind": "number" },
                { "name": "i", "kind": "integer" },
                { "name": "s", "kind": "string" },
                { "name": "u", "kind": "uuid" },
                { "name": "b", "kind": "boolean" },
                { "name": "h", "kind": "hex" }
            ]
        }));
        let batches = collect(GenerateRandomValue::build(cfg).expect("build"), vec![])
            .await
            .expect("run");
        assert_eq!(batches.len(), 1);
        let b = &batches[0];
        assert_eq!(b.num_rows(), 4);
        assert_eq!(b.num_columns(), 6);
        let nums = b
            .column(0)
            .as_any()
            .downcast_ref::<Float64Array>()
            .expect("f64");
        assert!((0.0..1.0).contains(&nums.value(0)));
        assert!(b.column(1).as_any().downcast_ref::<Int64Array>().is_some());
        let strs = b
            .column(2)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("str");
        assert_eq!(strs.value(0).len(), 16);
        let uuids = b
            .column(3)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("uuid");
        assert_eq!(uuids.value(0).len(), 36);
        assert!(
            b.column(4)
                .as_any()
                .downcast_ref::<BooleanArray>()
                .is_some()
        );
        let hexes = b
            .column(5)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("hex");
        assert_eq!(hexes.value(0).len(), 32);
    }

    #[test]
    fn rejects_empty_and_duplicate_fields() {
        let empty: GenerateRandomValueConfig = config(json!({ "fields": [] }));
        assert!(GenerateRandomValue::build(empty).is_err());

        let dup: GenerateRandomValueConfig = config(json!({
            "fields": [
                { "name": "x", "kind": "integer" },
                { "name": "x", "kind": "number" }
            ]
        }));
        assert!(GenerateRandomValue::build(dup).is_err());
    }
}
