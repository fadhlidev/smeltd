//! `sample_records`: filters incoming records by 1-based line numbers or
//! inclusive ranges (e.g. `"1..5,10,20..25"`).
//!
//! ```yaml
//! - id: pick_rows
//!   type: sample_records
//!   lines_range: "1..3,5"
//! ```

use std::sync::Arc;

use arrow_array::UInt32Array;
use arrow_array::builder::Int64Builder;
use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use arrow_select::take::take_record_batch;
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};

/// Node type marker.
pub struct SampleRecords;

/// Config of [`SampleRecords`].
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SampleRecordsConfig {
    /// Comma-separated 1-based line numbers or inclusive ranges (e.g. `"1..5,10,20..25"`).
    pub lines_range: String,
    /// Optional output column recording each emitted row's original 1-based line number.
    #[serde(default)]
    pub line_number_field: Option<String>,
}

/// One parsed inclusive 1-based line range `[start, end]`.
#[derive(Debug, Clone, Copy)]
struct LineRange {
    /// Inclusive 1-based start.
    start: u64,
    /// Inclusive 1-based end.
    end: u64,
}

impl LineRange {
    /// Returns `true` when 1-based `line` falls inside this range.
    fn contains(self, line: u64) -> bool {
        line >= self.start && line <= self.end
    }
}

/// Parses `"1..5,10,20..25"` into validated inclusive 1-based ranges.
fn parse_ranges(spec: &str) -> Result<Vec<LineRange>, Diagnostic> {
    let mut out = Vec::new();
    for part in spec.split(',').map(str::trim).filter(|s| !s.is_empty()) {
        if let Some((a, b)) = part.split_once("..") {
            let start: u64 = a.trim().parse().map_err(|_| {
                Diagnostic::error(format!("Invalid range start in \"{part}\"."))
                    .at_path(KeyPath::root().key("lines_range"))
            })?;
            let end: u64 = b.trim().parse().map_err(|_| {
                Diagnostic::error(format!("Invalid range end in \"{part}\"."))
                    .at_path(KeyPath::root().key("lines_range"))
            })?;
            if start == 0 || end < start {
                return Err(Diagnostic::error(format!(
                    "Range \"{part}\" must be 1-based with start <= end."
                ))
                .at_path(KeyPath::root().key("lines_range")));
            }
            out.push(LineRange { start, end });
        } else {
            let n: u64 = part.parse().map_err(|_| {
                Diagnostic::error(format!("Invalid line number \"{part}\"."))
                    .at_path(KeyPath::root().key("lines_range"))
            })?;
            if n == 0 {
                return Err(
                    Diagnostic::error("Line numbers are 1-based (must be >= 1).")
                        .at_path(KeyPath::root().key("lines_range")),
                );
            }
            out.push(LineRange { start: n, end: n });
        }
    }
    if out.is_empty() {
        return Err(
            Diagnostic::error("`lines_range` must specify at least one line or range.")
                .at_path(KeyPath::root().key("lines_range")),
        );
    }
    Ok(out)
}

impl NodeSpec for SampleRecords {
    const TYPE: &'static str = "sample_records";
    const CATEGORY: Category = Category::Statistics;
    const ICON: &'static str = "filter";
    type Config = SampleRecordsConfig;
    const DESCRIPTION: &'static str = "Selects records whose 1-based stream line number matches a configured list of lines or ranges.";
    const EXAMPLE: &'static str = r#"- id: pick_rows
  type: sample_records
  lines_range: "1..3,5"
"#;

    /// Parses and validates `lines_range`.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        let ranges = parse_ranges(&config.lines_range)?;
        let max_line = ranges.iter().map(|r| r.end).max().unwrap_or(0);
        Ok(Box::new(Runner {
            ranges,
            max_line,
            line_number_field: config.line_number_field,
        }))
    }
}

/// Runnable `sample_records` node.
struct Runner {
    /// Parsed 1-based inclusive ranges.
    ranges: Vec<LineRange>,
    /// Highest requested 1-based line number (enables early stop).
    max_line: u64,
    /// Optional line-number output column.
    line_number_field: Option<String>,
}

impl Node for Runner {
    /// Selects matching rows from each incoming batch and stops early once past `max_line`.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let mut line_no = 0u64;
            while let Some(batch) = io.input.recv().await {
                if io.env.cancel.is_cancelled() || line_no >= self.max_line {
                    break;
                }
                let mut take_indices = Vec::new();
                let mut matched_lines = Vec::new();
                for row in 0..batch.num_rows() {
                    line_no += 1;
                    if self.ranges.iter().any(|r| r.contains(line_no)) {
                        take_indices.push(row as u32);
                        matched_lines.push(line_no as i64);
                    }
                }
                if take_indices.is_empty() {
                    continue;
                }
                let idx_arr = UInt32Array::from(take_indices);
                let mut sliced = take_record_batch(&batch, &idx_arr).map_err(|e| {
                    Diagnostic::error("Failed to slice sampled records.").with_detail(e.to_string())
                })?;
                if let Some(lf) = &self.line_number_field {
                    let mut lb = Int64Builder::with_capacity(matched_lines.len());
                    for l in matched_lines {
                        lb.append_value(l);
                    }
                    let mut fields: Vec<Arc<Field>> =
                        sliced.schema().fields().iter().cloned().collect();
                    fields.push(Arc::new(Field::new(lf, DataType::Int64, false)));
                    let mut cols = sliced.columns().to_vec();
                    cols.push(Arc::new(lb.finish()) as ArrayRef);
                    sliced =
                        RecordBatch::try_new(Arc::new(Schema::new(fields)), cols).map_err(|e| {
                            Diagnostic::error("Failed to attach line number column.")
                                .with_detail(e.to_string())
                        })?;
                }
                if !io.output.send(sliced).await {
                    break;
                }
            }
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use arrow_array::Int64Array;
    use serde_json::json;

    use super::*;
    use crate::nodes::testing::{collect, config};

    #[tokio::test]
    async fn selects_specified_line_ranges() {
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(
            schema,
            vec![Arc::new(Int64Array::from(vec![10, 20, 30, 40, 50, 60]))],
        )
        .expect("batch");

        let cfg: SampleRecordsConfig = config(json!({
            "lines_range": "2..3,5",
            "line_number_field": "ln"
        }));
        let out = collect(SampleRecords::build(cfg).expect("build"), vec![batch])
            .await
            .expect("run");
        let vals = out[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("i64");
        let lns = out[0]
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("i64");
        assert_eq!(vals.values(), &[20, 30, 50]);
        assert_eq!(lns.values(), &[2, 3, 5]);
    }
}
