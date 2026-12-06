//! Arrow [`RecordBatch`] column profiler computing per-column statistics
//! (null rate, distinct count, min/max, numeric mean & standard deviation,
//! and top frequent values).

use std::collections::{BTreeMap, HashMap};

use arrow_array::cast::AsArray;
use arrow_array::types::{
    Float32Type, Float64Type, Int8Type, Int16Type, Int32Type, Int64Type, UInt8Type, UInt16Type,
    UInt32Type, UInt64Type,
};
use arrow_array::{Array, RecordBatch};
use arrow_cast::display::ArrayFormatter;
use arrow_schema::DataType;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use utoipa::ToSchema;

/// Maximum number of frequent values returned per column.
const MAX_TOP_VALUES: usize = 5;

/// Request body for `POST /api/v1/quality/profile`.
#[derive(Debug, Clone, Default, Deserialize, ToSchema)]
pub struct ProfileRequest {
    /// Project-relative pipeline file (`*.pipeline.yaml`).
    #[serde(default)]
    pub pipeline_path: Option<String>,
    /// Inline YAML pipeline definition (alternative to `pipeline_path`).
    #[serde(default)]
    pub definition: Option<String>,
    /// Target node ID to profile (defaults to the pipeline's last node).
    #[serde(default)]
    pub node: Option<String>,
    /// Maximum rows to sample (default `10_000`, capped at `50_000`).
    #[serde(default)]
    pub limit: Option<usize>,
    /// Optional environment name (`env/<name>.yaml`).
    #[serde(default)]
    pub env: Option<String>,
    /// Optional run parameters.
    #[serde(default)]
    #[schema(value_type = Object)]
    pub params: BTreeMap<String, Value>,
}

/// One frequent value entry inside [`ColumnProfile::top_values`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct TopValue {
    /// Formatted value text.
    pub value: String,
    /// Number of occurrences across sampled rows.
    pub count: u64,
}

/// Statistical profile of a single column.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct ColumnProfile {
    /// Column name.
    pub name: String,
    /// Arrow data type name.
    pub data_type: String,
    /// Total sampled rows.
    pub row_count: u64,
    /// Number of null cells.
    pub null_count: u64,
    /// Percentage of null cells (`0.0`–`100.0`).
    pub null_rate: f64,
    /// Number of distinct non-null values.
    pub distinct_count: u64,
    /// Minimum observed value (numeric or lexicographical).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min: Option<String>,
    /// Maximum observed value (numeric or lexicographical).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max: Option<String>,
    /// Arithmetic mean for numeric columns.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mean: Option<f64>,
    /// Population standard deviation for numeric columns.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stddev: Option<f64>,
    /// Most frequent non-null values (up to 5).
    pub top_values: Vec<TopValue>,
}

/// Full data profiling report returned by `POST /api/v1/quality/profile`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct ProfileReport {
    /// Profiled pipeline path, if loaded from project files.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pipeline_path: Option<String>,
    /// Profiled node ID.
    pub node: String,
    /// Total sampled rows.
    pub row_count: u64,
    /// Number of columns profiled.
    pub column_count: usize,
    /// Per-column statistical profiles in schema order.
    pub columns: Vec<ColumnProfile>,
}

/// Computes per-column statistics across a slice of Arrow [`RecordBatch`]es.
pub fn profile_batches(batches: &[RecordBatch]) -> (u64, Vec<ColumnProfile>) {
    let Some(first) = batches.first() else {
        return (0, Vec::new());
    };
    let schema = first.schema();
    let total_rows: u64 = batches.iter().map(|b| b.num_rows() as u64).sum();

    let mut profiles = Vec::with_capacity(schema.fields().len());
    for (col_idx, field) in schema.fields().iter().enumerate() {
        let mut null_count: u64 = 0;
        let mut freq: HashMap<String, u64> = HashMap::new();
        let mut nums: Vec<f64> = Vec::new();
        let mut str_min: Option<String> = None;
        let mut str_max: Option<String> = None;

        for batch in batches {
            if batch.num_rows() == 0 {
                continue;
            }
            let arr = batch.column(col_idx);
            null_count += arr.null_count() as u64;
            collect_numeric_values(arr.as_ref(), &mut nums);

            if let Ok(fmt) = ArrayFormatter::try_new(arr.as_ref(), &Default::default()) {
                for row in 0..arr.len() {
                    if arr.is_null(row) {
                        continue;
                    }
                    let text = fmt.value(row).to_string();
                    if str_min.as_ref().is_none_or(|m| text < *m) {
                        str_min = Some(text.clone());
                    }
                    if str_max.as_ref().is_none_or(|m| text > *m) {
                        str_max = Some(text.clone());
                    }
                    *freq.entry(text).or_insert(0) += 1;
                }
            }
        }

        let distinct_count = freq.len() as u64;
        let null_rate = if total_rows == 0 {
            0.0
        } else {
            ((null_count as f64 / total_rows as f64) * 10_000.0).round() / 100.0
        };

        let (min, max, mean, stddev) = if !nums.is_empty() {
            let mut n_min = f64::INFINITY;
            let mut n_max = f64::NEG_INFINITY;
            let mut sum = 0.0_f64;
            for &v in &nums {
                if v < n_min {
                    n_min = v;
                }
                if v > n_max {
                    n_max = v;
                }
                sum += v;
            }
            let m = sum / nums.len() as f64;
            let var = nums.iter().map(|v| (v - m).powi(2)).sum::<f64>() / nums.len() as f64;
            let sd = var.sqrt();
            (
                Some(format_num(n_min)),
                Some(format_num(n_max)),
                Some(round4(m)),
                Some(round4(sd)),
            )
        } else {
            (str_min, str_max, None, None)
        };

        let mut top: Vec<TopValue> = freq
            .into_iter()
            .map(|(value, count)| TopValue { value, count })
            .collect();
        top.sort_by(|a, b| b.count.cmp(&a.count).then_with(|| a.value.cmp(&b.value)));
        top.truncate(MAX_TOP_VALUES);

        profiles.push(ColumnProfile {
            name: field.name().clone(),
            data_type: field.data_type().to_string(),
            row_count: total_rows,
            null_count,
            null_rate,
            distinct_count,
            min,
            max,
            mean,
            stddev,
            top_values: top,
        });
    }

    (total_rows, profiles)
}

/// Extracts non-null numeric values as `f64` when `arr` has a primitive numeric Arrow type.
pub(crate) fn collect_numeric_values(arr: &dyn Array, out: &mut Vec<f64>) {
    match arr.data_type() {
        DataType::Int8 => {
            for v in arr.as_primitive::<Int8Type>().iter().flatten() {
                out.push(f64::from(v));
            }
        }
        DataType::Int16 => {
            for v in arr.as_primitive::<Int16Type>().iter().flatten() {
                out.push(f64::from(v));
            }
        }
        DataType::Int32 => {
            for v in arr.as_primitive::<Int32Type>().iter().flatten() {
                out.push(f64::from(v));
            }
        }
        DataType::Int64 => {
            for v in arr.as_primitive::<Int64Type>().iter().flatten() {
                out.push(v as f64);
            }
        }
        DataType::UInt8 => {
            for v in arr.as_primitive::<UInt8Type>().iter().flatten() {
                out.push(f64::from(v));
            }
        }
        DataType::UInt16 => {
            for v in arr.as_primitive::<UInt16Type>().iter().flatten() {
                out.push(f64::from(v));
            }
        }
        DataType::UInt32 => {
            for v in arr.as_primitive::<UInt32Type>().iter().flatten() {
                out.push(f64::from(v));
            }
        }
        DataType::UInt64 => {
            for v in arr.as_primitive::<UInt64Type>().iter().flatten() {
                out.push(v as f64);
            }
        }
        DataType::Float32 => {
            for v in arr.as_primitive::<Float32Type>().iter().flatten() {
                if v.is_finite() {
                    out.push(f64::from(v));
                }
            }
        }
        DataType::Float64 => {
            for v in arr.as_primitive::<Float64Type>().iter().flatten() {
                if v.is_finite() {
                    out.push(v);
                }
            }
        }
        _ => {}
    }
}

/// Formats a finite `f64` cleanly (dropping `.0` for exact integers).
fn format_num(v: f64) -> String {
    if v.fract() == 0.0 && v.abs() < 1e15 {
        format!("{}", v as i64)
    } else {
        format!("{:.4}", v)
            .trim_end_matches('0')
            .trim_end_matches('.')
            .to_string()
    }
}

/// Rounds a float to 4 decimal places.
fn round4(v: f64) -> f64 {
    (v * 10_000.0).round() / 10_000.0
}
