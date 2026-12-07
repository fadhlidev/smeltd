//! `discover_metadata_from_a_text_file`: samples a delimited text file to
//! detect its delimiter, header presence, column names, inferred types, and
//! maximum field lengths.
//!
//! ```yaml
//! - id: sniff_csv
//!   type: discover_metadata_from_a_text_file
//!   file: data/orders.csv
//!   sample_rows: 100
//! ```

use std::fs::File;
use std::io::{BufRead, BufReader};
use std::path::PathBuf;
use std::sync::Arc;

use arrow_array::builder::{BooleanBuilder, Int64Builder, StringBuilder};
use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};

/// Node type marker.
pub struct DiscoverMetadataFromATextFile;

/// Config of [`DiscoverMetadataFromATextFile`].
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct DiscoverMetadataFromATextFileConfig {
    /// Path to the delimited text file (relative to the definition folder).
    pub file: String,
    /// Optional explicit single-character delimiter (auto-detected when omitted).
    #[serde(default)]
    pub delimiter: Option<String>,
    /// Maximum number of lines to inspect (default `100`).
    #[serde(default = "default_sample_rows")]
    pub sample_rows: usize,
}

/// Default `sample_rows: 100`.
fn default_sample_rows() -> usize {
    100
}

impl NodeSpec for DiscoverMetadataFromATextFile {
    const TYPE: &'static str = "discover_metadata_from_a_text_file";
    const CATEGORY: Category = Category::Input;
    const ICON: &'static str = "scan-search";
    type Config = DiscoverMetadataFromATextFileConfig;
    const DESCRIPTION: &'static str = "Samples a delimited text file to infer its delimiter, header row, column names, data types, and max lengths.";
    const EXAMPLE: &'static str = r#"- id: sniff_csv
  type: discover_metadata_from_a_text_file
  file: data/orders.csv
  sample_rows: 100
"#;

    /// Validates non-blank `file` and optional single-char `delimiter`.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        if config.file.trim().is_empty() {
            return Err(
                Diagnostic::error("`file` must not be blank.").at_path(KeyPath::root().key("file"))
            );
        }
        if let Some(d) = &config.delimiter
            && d.chars().count() != 1
        {
            return Err(Diagnostic::error("`delimiter` must be a single character.")
                .at_path(KeyPath::root().key("delimiter")));
        }
        Ok(Box::new(Runner { config }))
    }
}

/// Auto-detects the most consistent delimiter among `,`, `;`, `\t`, and `|`.
fn detect_delimiter(lines: &[String]) -> char {
    let candidates = [',', ';', '\t', '|'];
    let mut best = ',';
    let mut best_score = 0usize;
    for cand in candidates {
        let counts: Vec<usize> = lines
            .iter()
            .map(|l| l.chars().filter(|&c| c == cand).count())
            .filter(|&c| c > 0)
            .collect();
        if counts.is_empty() {
            continue;
        }
        let first = counts[0];
        let consistent = counts.iter().filter(|&&c| c == first).count();
        let score = consistent * first;
        if score > best_score {
            best_score = score;
            best = cand;
        }
    }
    best
}

/// Infers the tightest scalar type across non-empty sample values.
fn infer_type(samples: &[&str]) -> &'static str {
    let non_empty: Vec<&str> = samples
        .iter()
        .copied()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .collect();
    if non_empty.is_empty() {
        return "string";
    }
    if non_empty.iter().all(|s| s.parse::<i64>().is_ok()) {
        return "integer";
    }
    if non_empty.iter().all(|s| s.parse::<f64>().is_ok()) {
        return "number";
    }
    if non_empty
        .iter()
        .all(|s| matches!(s.to_ascii_lowercase().as_str(), "true" | "false"))
    {
        return "boolean";
    }
    "string"
}

/// Returns `true` when `first_row` looks like column headers rather than data.
fn looks_like_header(first_row: &[&str], data_rows: &[Vec<&str>]) -> bool {
    if data_rows.is_empty() {
        return false;
    }
    let first_all_text = first_row
        .iter()
        .all(|c| c.trim().parse::<f64>().is_err() && !c.trim().is_empty());
    let data_has_number = data_rows
        .iter()
        .any(|r| r.iter().any(|c| c.trim().parse::<f64>().is_ok()));
    first_all_text && data_has_number
}

/// Runnable `discover_metadata_from_a_text_file` node.
struct Runner {
    /// Validated config.
    config: DiscoverMetadataFromATextFileConfig,
}

impl Node for Runner {
    /// Reads sample lines and emits one metadata record per discovered column.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let path = PathBuf::from(io.vars.place(&self.config.file, None)?.shown());
            let file = File::open(&path).map_err(|e| {
                Diagnostic::error(format!("Cannot open \"{}\": {e}", path.display()))
            })?;
            let max_lines = self.config.sample_rows.max(1) + 1;
            let lines: Vec<String> = BufReader::new(file)
                .lines()
                .take(max_lines)
                .collect::<Result<Vec<_>, _>>()
                .map_err(|e| Diagnostic::error(format!("Read error: {e}")))?
                .into_iter()
                .filter(|l| !l.trim().is_empty())
                .collect();
            if lines.is_empty() {
                return Ok(());
            }

            let delim = self
                .config
                .delimiter
                .as_deref()
                .and_then(|s| s.chars().next())
                .unwrap_or_else(|| detect_delimiter(&lines));

            let split_rows: Vec<Vec<&str>> = lines
                .iter()
                .map(|l| l.split(delim).map(|c| c.trim().trim_matches('"')).collect())
                .collect();

            let has_header = looks_like_header(&split_rows[0], &split_rows[1..]);
            let col_count = split_rows.iter().map(Vec::len).max().unwrap_or(0);
            let data_slice = if has_header {
                &split_rows[1..]
            } else {
                &split_rows[..]
            };

            let mut name_b = StringBuilder::new();
            let mut type_b = StringBuilder::new();
            let mut len_b = Int64Builder::new();
            let mut null_b = Int64Builder::new();
            let mut delim_b = StringBuilder::new();
            let mut hdr_b = BooleanBuilder::new();

            for col_idx in 0..col_count {
                let col_name = if has_header {
                    split_rows[0]
                        .get(col_idx)
                        .copied()
                        .filter(|s| !s.is_empty())
                        .map(String::from)
                        .unwrap_or_else(|| format!("field_{}", col_idx + 1))
                } else {
                    format!("field_{}", col_idx + 1)
                };
                let vals: Vec<&str> = data_slice
                    .iter()
                    .map(|r| r.get(col_idx).copied().unwrap_or(""))
                    .collect();
                let inferred = infer_type(&vals);
                let max_len = vals.iter().map(|s| s.chars().count()).max().unwrap_or(0) as i64;
                let nulls = vals.iter().filter(|s| s.trim().is_empty()).count() as i64;

                name_b.append_value(col_name);
                type_b.append_value(inferred);
                len_b.append_value(max_len);
                null_b.append_value(nulls);
                delim_b.append_value(delim.to_string());
                hdr_b.append_value(has_header);
            }

            let schema = Arc::new(Schema::new(vec![
                Field::new("name", DataType::Utf8, false),
                Field::new("inferred_type", DataType::Utf8, false),
                Field::new("max_length", DataType::Int64, false),
                Field::new("null_count", DataType::Int64, false),
                Field::new("delimiter", DataType::Utf8, false),
                Field::new("has_header", DataType::Boolean, false),
            ]));
            let batch = RecordBatch::try_new(
                schema,
                vec![
                    Arc::new(name_b.finish()) as ArrayRef,
                    Arc::new(type_b.finish()) as ArrayRef,
                    Arc::new(len_b.finish()) as ArrayRef,
                    Arc::new(null_b.finish()) as ArrayRef,
                    Arc::new(delim_b.finish()) as ArrayRef,
                    Arc::new(hdr_b.finish()) as ArrayRef,
                ],
            )
            .map_err(|e| {
                Diagnostic::error("Failed to build discovered metadata batch.")
                    .with_detail(e.to_string())
            })?;
            let _ = io.output.send(batch).await;
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::nodes::testing::{collect, config};
    use arrow_array::{BooleanArray, StringArray};
    use serde_json::json;

    #[tokio::test]
    async fn discovers_delimiter_header_and_column_types() {
        let dir = tempfile::tempdir().expect("tmp");
        let file = dir.path().join("orders.tsv");
        std::fs::write(
            &file,
            "id\tamount\tactive\tnote\n1\t12.5\ttrue\thello\n2\t99.0\tfalse\t\n",
        )
        .expect("write");

        let cfg: DiscoverMetadataFromATextFileConfig = config(json!({
            "file": file.display().to_string()
        }));
        let out = collect(
            DiscoverMetadataFromATextFile::build(cfg).expect("build"),
            vec![],
        )
        .await
        .expect("run");
        let names = out[0]
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("names");
        let types = out[0]
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("types");
        let delims = out[0]
            .column(4)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("delims");
        let hdrs = out[0]
            .column(5)
            .as_any()
            .downcast_ref::<BooleanArray>()
            .expect("hdrs");

        assert_eq!(names.value(0), "id");
        assert_eq!(types.value(0), "integer");
        assert_eq!(types.value(1), "number");
        assert_eq!(types.value(2), "boolean");
        assert_eq!(types.value(3), "string");
        assert_eq!(delims.value(0), "\t");
        assert!(hdrs.value(0));
    }
}
