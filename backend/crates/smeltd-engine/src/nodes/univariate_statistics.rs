//! `univariate_statistics`: computes summary statistics (`n`, `mean`,
//! `std_dev`, `min`, `max`, `median`) for one or more numeric input columns.
//!
//! ```yaml
//! - id: stats
//!   type: univariate_statistics
//!   fields: [amount, quantity]
//! ```

use std::sync::Arc;

use arrow_array::builder::{Float64Builder, Int64Builder, StringBuilder};
use arrow_array::{Array, ArrayRef, RecordBatch};
use arrow_cast::display::array_value_to_string;
use arrow_schema::{DataType, Field, Schema};
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};

/// Node type marker.
pub struct UnivariateStatistics;

/// Config of [`UnivariateStatistics`].
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct UnivariateStatisticsConfig {
    /// Numeric input columns to analyze.
    pub fields: Vec<String>,
}

impl NodeSpec for UnivariateStatistics {
    const TYPE: &'static str = "univariate_statistics";
    const CATEGORY: Category = Category::Statistics;
    const ICON: &'static str = "bar-chart-3";
    type Config = UnivariateStatisticsConfig;
    const DESCRIPTION: &'static str = "Computes univariate statistics (n, mean, std_dev, min, max, median) for each configured numeric field.";
    const EXAMPLE: &'static str = r#"- id: stats
  type: univariate_statistics
  fields: [amount, quantity]
"#;

    /// Validates non-empty `fields`.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        if config.fields.is_empty() {
            return Err(
                Diagnostic::error("`fields` must contain at least one numeric column.")
                    .at_path(KeyPath::root().key("fields")),
            );
        }
        Ok(Box::new(Runner { config }))
    }
}

/// Parses a single numeric cell into `f64`.
fn cell_as_f64(col: &dyn Array, row: usize) -> Option<f64> {
    if col.is_null(row) {
        return None;
    }
    let s = array_value_to_string(col, row).ok()?;
    s.trim().parse::<f64>().ok().filter(|v| v.is_finite())
}

/// Runnable `univariate_statistics` node.
struct Runner {
    /// Validated config.
    config: UnivariateStatisticsConfig,
}

impl Node for Runner {
    /// Accumulates numeric values for every requested column and emits one summary row per field.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let mut series: Vec<Vec<f64>> = vec![Vec::new(); self.config.fields.len()];

            while let Some(batch) = io.input.recv().await {
                if io.env.cancel.is_cancelled() {
                    return Ok(());
                }
                let schema = batch.schema();
                for (i, name) in self.config.fields.iter().enumerate() {
                    let idx = schema.index_of(name).map_err(|_| {
                        Diagnostic::error(format!("Column \"{name}\" not found in input."))
                    })?;
                    let col = batch.column(idx);
                    for row in 0..batch.num_rows() {
                        if let Some(v) = cell_as_f64(col.as_ref(), row) {
                            series[i].push(v);
                        }
                    }
                }
            }

            let mut field_b = StringBuilder::new();
            let mut n_b = Int64Builder::new();
            let mut mean_b = Float64Builder::new();
            let mut std_b = Float64Builder::new();
            let mut min_b = Float64Builder::new();
            let mut max_b = Float64Builder::new();
            let mut med_b = Float64Builder::new();

            for (name, mut vals) in self.config.fields.iter().zip(series) {
                field_b.append_value(name);
                let n = vals.len();
                n_b.append_value(n as i64);
                if n == 0 {
                    mean_b.append_null();
                    std_b.append_null();
                    min_b.append_null();
                    max_b.append_null();
                    med_b.append_null();
                    continue;
                }
                vals.sort_by(f64::total_cmp);
                let mean = vals.iter().sum::<f64>() / (n as f64);
                let variance = if n > 1 {
                    vals.iter().map(|v| (v - mean).powi(2)).sum::<f64>() / ((n - 1) as f64)
                } else {
                    0.0
                };
                let median = if n % 2 == 1 {
                    vals[n / 2]
                } else {
                    (vals[n / 2 - 1] + vals[n / 2]) / 2.0
                };
                mean_b.append_value(mean);
                std_b.append_value(variance.sqrt());
                min_b.append_value(vals[0]);
                max_b.append_value(vals[n - 1]);
                med_b.append_value(median);
            }

            let schema = Arc::new(Schema::new(vec![
                Field::new("field", DataType::Utf8, false),
                Field::new("n", DataType::Int64, false),
                Field::new("mean", DataType::Float64, true),
                Field::new("std_dev", DataType::Float64, true),
                Field::new("min", DataType::Float64, true),
                Field::new("max", DataType::Float64, true),
                Field::new("median", DataType::Float64, true),
            ]));
            let batch = RecordBatch::try_new(
                schema,
                vec![
                    Arc::new(field_b.finish()) as ArrayRef,
                    Arc::new(n_b.finish()) as ArrayRef,
                    Arc::new(mean_b.finish()) as ArrayRef,
                    Arc::new(std_b.finish()) as ArrayRef,
                    Arc::new(min_b.finish()) as ArrayRef,
                    Arc::new(max_b.finish()) as ArrayRef,
                    Arc::new(med_b.finish()) as ArrayRef,
                ],
            )
            .map_err(|e| {
                Diagnostic::error("Failed to build univariate statistics batch.")
                    .with_detail(e.to_string())
            })?;
            let _ = io.output.send(batch).await;
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use arrow_array::{Float64Array, Int64Array};
    use serde_json::json;

    use super::*;
    use crate::nodes::testing::{collect, config};

    #[tokio::test]
    async fn computes_univariate_summary_stats() {
        let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Float64, true)]));
        let batch = RecordBatch::try_new(
            schema,
            vec![Arc::new(Float64Array::from(vec![
                Some(10.0),
                Some(20.0),
                Some(30.0),
                Some(40.0),
                None,
            ]))],
        )
        .expect("batch");

        let cfg: UnivariateStatisticsConfig = config(json!({ "fields": ["x"] }));
        let out = collect(
            UnivariateStatistics::build(cfg).expect("build"),
            vec![batch],
        )
        .await
        .expect("run");
        assert_eq!(
            out[0]
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("n")
                .value(0),
            4
        );
        assert!(
            (out[0]
                .column(2)
                .as_any()
                .downcast_ref::<Float64Array>()
                .expect("mean")
                .value(0)
                - 25.0)
                .abs()
                < 1e-9
        );
        assert!(
            (out[0]
                .column(6)
                .as_any()
                .downcast_ref::<Float64Array>()
                .expect("median")
                .value(0)
                - 25.0)
                .abs()
                < 1e-9
        );
    }
}
