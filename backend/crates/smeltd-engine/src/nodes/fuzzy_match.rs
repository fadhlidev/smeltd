//! `fuzzy_match`: matches a text field from the main stream against a `lookup`
//! info stream using string-similarity algorithms (Jaro-Winkler, Jaro,
//! Levenshtein, or Damerau-Levenshtein).
//!
//! ```yaml
//! - id: match_city
//!   type: fuzzy_match
//!   main_field: raw_city
//!   lookup_field: canonical_city
//!   algorithm: jaro_winkler
//!   min_score: 0.8
//! ```

use std::sync::Arc;

use arrow_array::builder::{Float64Builder, StringBuilder};
use arrow_array::{ArrayRef, RecordBatch};
use arrow_cast::display::array_value_to_string;
use arrow_schema::{DataType, Field, Schema};
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};

/// Node type marker.
pub struct FuzzyMatch;

/// Supported fuzzy string-similarity algorithms.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum FuzzyAlgorithm {
    /// Jaro-Winkler similarity in `0.0..=1.0` (higher is better).
    #[default]
    JaroWinkler,
    /// Jaro similarity in `0.0..=1.0` (higher is better).
    Jaro,
    /// Normalized Levenshtein similarity in `0.0..=1.0` (higher is better).
    Levenshtein,
    /// Normalized Damerau-Levenshtein similarity in `0.0..=1.0` (higher is better).
    DamerauLevenshtein,
}

/// Config of [`FuzzyMatch`].
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct FuzzyMatchConfig {
    /// Column in the main input stream to match.
    pub main_field: String,
    /// Column in the `lookup` info stream containing candidate values.
    pub lookup_field: String,
    /// Similarity algorithm (default `jaro_winkler`).
    #[serde(default)]
    pub algorithm: FuzzyAlgorithm,
    /// Minimum normalized similarity score in `0.0..=1.0` to accept a match (default `0.8`).
    #[serde(default = "default_min_score")]
    pub min_score: f64,
    /// Output column receiving the best-matching lookup string (default `"match"`).
    #[serde(default = "default_match_field")]
    pub match_field: String,
    /// Output column receiving the similarity score (default `"match_score"`).
    #[serde(default = "default_score_field")]
    pub score_field: String,
    /// Compare strings case-insensitively (default `true`).
    #[serde(default = "default_case_insensitive")]
    pub case_insensitive: bool,
}

/// Default `min_score: 0.8`.
fn default_min_score() -> f64 {
    0.8
}

/// Default `match_field`.
fn default_match_field() -> String {
    "match".to_string()
}

/// Default `score_field`.
fn default_score_field() -> String {
    "match_score".to_string()
}

/// Default `case_insensitive: true`.
fn default_case_insensitive() -> bool {
    true
}

impl NodeSpec for FuzzyMatch {
    const TYPE: &'static str = "fuzzy_match";
    const CATEGORY: Category = Category::Lookup;
    const ICON: &'static str = "sparkles";
    const INPUTS: &'static [&'static str] = &["lookup"];
    type Config = FuzzyMatchConfig;
    const DESCRIPTION: &'static str = "Finds the closest approximate string match for each record against a `lookup` info stream using Jaro-Winkler, Jaro, Levenshtein, or Damerau-Levenshtein.";
    const EXAMPLE: &'static str = r#"- id: match_city
  type: fuzzy_match
  main_field: raw_city
  lookup_field: canonical_city
  algorithm: jaro_winkler
  min_score: 0.8
"#;

    /// Validates non-blank fields and `min_score` bounds.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        if config.main_field.trim().is_empty() {
            return Err(Diagnostic::error("`main_field` must not be blank.")
                .at_path(KeyPath::root().key("main_field")));
        }
        if config.lookup_field.trim().is_empty() {
            return Err(Diagnostic::error("`lookup_field` must not be blank.")
                .at_path(KeyPath::root().key("lookup_field")));
        }
        if !(0.0..=1.0).contains(&config.min_score) {
            return Err(Diagnostic::error("`min_score` must be in `0.0..=1.0`.")
                .at_path(KeyPath::root().key("min_score")));
        }
        Ok(Box::new(Runner { config }))
    }
}

/// Computes normalized similarity in `0.0..=1.0` for `algo`.
fn similarity(algo: FuzzyAlgorithm, a: &str, b: &str) -> f64 {
    match algo {
        FuzzyAlgorithm::JaroWinkler => strsim::jaro_winkler(a, b),
        FuzzyAlgorithm::Jaro => strsim::jaro(a, b),
        FuzzyAlgorithm::Levenshtein => strsim::normalized_levenshtein(a, b),
        FuzzyAlgorithm::DamerauLevenshtein => strsim::normalized_damerau_levenshtein(a, b),
    }
}

/// Runnable `fuzzy_match` node.
struct Runner {
    /// Validated config.
    config: FuzzyMatchConfig,
}

impl Node for Runner {
    /// Buffers the `lookup` info stream, then scores each main-stream record.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let mut lookup_in = io.info.take("lookup");
            let mut candidates: Vec<(String, String)> = Vec::new();
            while let Some(lbatch) = lookup_in.recv().await {
                if io.env.cancel.is_cancelled() {
                    return Ok(());
                }
                let l_idx = lbatch
                    .schema()
                    .index_of(&self.config.lookup_field)
                    .map_err(|_| {
                        Diagnostic::error(format!(
                            "Lookup column \"{}\" not found in `lookup` stream.",
                            self.config.lookup_field
                        ))
                    })?;
                let l_col = lbatch.column(l_idx);
                for row in 0..lbatch.num_rows() {
                    if !l_col.is_null(row) {
                        let raw = array_value_to_string(l_col, row).unwrap_or_default();
                        let cmp = if self.config.case_insensitive {
                            raw.to_ascii_lowercase()
                        } else {
                            raw.clone()
                        };
                        candidates.push((raw, cmp));
                    }
                }
            }

            while let Some(batch) = io.input.recv().await {
                if io.env.cancel.is_cancelled() {
                    break;
                }
                let schema = batch.schema();
                let m_idx = schema.index_of(&self.config.main_field).map_err(|_| {
                    Diagnostic::error(format!(
                        "Column \"{}\" not found in main input.",
                        self.config.main_field
                    ))
                })?;
                let m_col = batch.column(m_idx);
                let mut match_b = StringBuilder::new();
                let mut score_b = Float64Builder::with_capacity(batch.num_rows());

                for row in 0..batch.num_rows() {
                    if m_col.is_null(row) {
                        match_b.append_null();
                        score_b.append_null();
                        continue;
                    }
                    let raw = array_value_to_string(m_col, row).unwrap_or_default();
                    let query = if self.config.case_insensitive {
                        raw.to_ascii_lowercase()
                    } else {
                        raw
                    };
                    let mut best: Option<(&str, f64)> = None;
                    for (orig, cand_cmp) in &candidates {
                        let s = similarity(self.config.algorithm, &query, cand_cmp);
                        if s >= self.config.min_score && best.is_none_or(|(_, bs)| s > bs) {
                            best = Some((orig.as_str(), s));
                        }
                    }
                    match best {
                        Some((m, s)) => {
                            match_b.append_value(m);
                            score_b.append_value((s * 1000.0).round() / 1000.0);
                        }
                        None => {
                            match_b.append_null();
                            score_b.append_null();
                        }
                    }
                }

                let mut fields: Vec<Arc<Field>> = schema.fields().iter().cloned().collect();
                fields.push(Arc::new(Field::new(
                    &self.config.match_field,
                    DataType::Utf8,
                    true,
                )));
                fields.push(Arc::new(Field::new(
                    &self.config.score_field,
                    DataType::Float64,
                    true,
                )));
                let mut cols = batch.columns().to_vec();
                cols.push(Arc::new(match_b.finish()) as ArrayRef);
                cols.push(Arc::new(score_b.finish()) as ArrayRef);
                let out =
                    RecordBatch::try_new(Arc::new(Schema::new(fields)), cols).map_err(|e| {
                        Diagnostic::error("Failed to append fuzzy_match columns.")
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
    use arrow_array::{Array, Float64Array, StringArray};
    use serde_json::json;

    use super::*;
    use crate::nodes::testing::config;
    use crate::pipeline::{InfoInputs, Input, NodeIo, Output, Stats};
    use smeltd_spec::Movement;

    #[tokio::test]
    async fn matches_closest_lookup_strings() {
        let stats = Arc::new(Stats::default());
        let (m_tx, m_rx) = async_channel::bounded(4);
        let (l_tx, l_rx) = async_channel::bounded(4);
        let (o_tx, o_rx) = async_channel::bounded(4);

        let main_batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("city", DataType::Utf8, false)])),
            vec![Arc::new(StringArray::from(vec!["Jakrta", "zzzzz"]))],
        )
        .expect("main");
        let lookup_batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "canon",
                DataType::Utf8,
                false,
            )])),
            vec![Arc::new(StringArray::from(vec!["Jakarta", "Bandung"]))],
        )
        .expect("lookup");
        m_tx.try_send(main_batch).expect("send m");
        drop(m_tx);
        l_tx.try_send(lookup_batch).expect("send l");
        drop(l_tx);

        let mut output = Output::new(Movement::Copy, stats.clone());
        output.connect(None, o_tx);
        let io = NodeIo {
            step: "fuzzy".into(),
            input: Input::new(Some(m_rx), stats.clone()),
            streams: Vec::new(),
            info: InfoInputs::new(
                vec![("lookup".into(), Input::new(Some(l_rx), stats.clone()))],
                stats,
            ),
            output,
            result: Arc::default(),
            vars: Arc::default(),
            env: Arc::default(),
        };

        let cfg: FuzzyMatchConfig = config(json!({
            "main_field": "city",
            "lookup_field": "canon",
            "algorithm": "jaro_winkler",
            "min_score": 0.85
        }));
        FuzzyMatch::build(cfg)
            .expect("build")
            .run(io)
            .await
            .expect("run");

        let out = o_rx.try_recv().expect("out");
        let matched = out
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("str");
        let scores = out
            .column(2)
            .as_any()
            .downcast_ref::<Float64Array>()
            .expect("f64");
        assert_eq!(matched.value(0), "Jakarta");
        assert!(scores.value(0) > 0.9);
        assert!(matched.is_null(1));
    }
}
