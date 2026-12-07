//! `reservoir_sampling`: draws a uniform random sample of `sample_size`
//! records from a stream of unknown length in a single pass (Algorithm R).
//!
//! ```yaml
//! - id: sample_100
//!   type: reservoir_sampling
//!   sample_size: 100
//!   seed: 42
//! ```

use arrow_array::RecordBatch;
use arrow_select::concat::concat_batches;
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};
use uuid::Uuid;

use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};

/// Node type marker.
pub struct ReservoirSampling;

/// Config of [`ReservoirSampling`].
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ReservoirSamplingConfig {
    /// Maximum number of records to retain in the random sample.
    pub sample_size: usize,
    /// Optional 64-bit PRNG seed for reproducible sampling.
    #[serde(default)]
    pub seed: Option<u64>,
}

impl NodeSpec for ReservoirSampling {
    const TYPE: &'static str = "reservoir_sampling";
    const CATEGORY: Category = Category::Statistics;
    const ICON: &'static str = "shuffle";
    type Config = ReservoirSamplingConfig;
    const DESCRIPTION: &'static str = "Draws a uniform random sample of `sample_size` records from an incoming stream in one pass using Algorithm R.";
    const EXAMPLE: &'static str = r#"- id: sample_100
  type: reservoir_sampling
  sample_size: 100
  seed: 42
"#;

    /// Validates `sample_size > 0`.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        if config.sample_size == 0 {
            return Err(Diagnostic::error("`sample_size` must be greater than 0.")
                .at_path(KeyPath::root().key("sample_size")));
        }
        Ok(Box::new(Runner { config }))
    }
}

/// SplitMix64 PRNG step.
fn next_u64(state: &mut u64) -> u64 {
    *state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
    let mut z = *state;
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

/// Runnable `reservoir_sampling` node.
struct Runner {
    /// Validated config.
    config: ReservoirSamplingConfig,
}

impl Node for Runner {
    /// Maintains a reservoir of single-row slices via Algorithm R and emits the concatenated sample.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let mut rng = self.config.seed.unwrap_or_else(|| {
                let b = *Uuid::now_v7().as_bytes();
                u64::from_le_bytes(b[0..8].try_into().unwrap_or([3; 8]))
            });
            let k = self.config.sample_size;
            let mut reservoir: Vec<RecordBatch> = Vec::with_capacity(k.min(1024));
            let mut seen = 0usize;
            let mut schema = None;

            while let Some(batch) = io.input.recv().await {
                if io.env.cancel.is_cancelled() {
                    return Ok(());
                }
                if schema.is_none() {
                    schema = Some(batch.schema());
                }
                for row in 0..batch.num_rows() {
                    seen += 1;
                    if reservoir.len() < k {
                        reservoir.push(batch.slice(row, 1));
                    } else {
                        let j = (next_u64(&mut rng) as usize) % seen;
                        if j < k {
                            reservoir[j] = batch.slice(row, 1);
                        }
                    }
                }
            }

            if let Some(sc) = schema
                && !reservoir.is_empty()
            {
                let out = concat_batches(&sc, &reservoir).map_err(|e| {
                    Diagnostic::error("Failed to concatenate reservoir sample.")
                        .with_detail(e.to_string())
                })?;
                let _ = io.output.send(out).await;
            }
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::Int64Array;
    use arrow_schema::{DataType, Field, Schema};
    use serde_json::json;

    use super::*;
    use crate::nodes::testing::{collect, config};

    #[tokio::test]
    async fn draws_exact_sample_size_deterministically() {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let vals: Vec<i64> = (1..=100).collect();
        let batch =
            RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vals))]).expect("batch");

        let cfg: ReservoirSamplingConfig = config(json!({ "sample_size": 10, "seed": 7 }));
        let out = collect(ReservoirSampling::build(cfg).expect("build"), vec![batch])
            .await
            .expect("run");
        assert_eq!(out[0].num_rows(), 10);
    }
}
