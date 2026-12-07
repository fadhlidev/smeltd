//! `get_files_records_count`: counts rows/lines across one or more files and
//! emits either per-file counts or a single aggregated total.
//!
//! ```yaml
//! - id: count_lines
//!   type: get_files_records_count
//!   files:
//!     - data/orders.csv
//!   per_file: true
//! ```

use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow_array::builder::{Int64Builder, StringBuilder};
use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use globset::GlobBuilder;
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};

/// Node type marker.
pub struct GetFilesRecordsCount;

/// Config of [`GetFilesRecordsCount`].
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct GetFilesRecordsCountConfig {
    /// File paths or glob patterns (relative to the definition folder).
    pub files: Vec<String>,
    /// Emit one row per matched file instead of one aggregated total (default `false`).
    #[serde(default)]
    pub per_file: bool,
    /// Output column name for the row count (default `"rows_count"`).
    #[serde(default = "default_rows_count_field")]
    pub rows_count_field: String,
    /// Optional output column name for the matched file count.
    #[serde(default)]
    pub files_count_field: Option<String>,
    /// Output column name for the file path when `per_file: true` (default `"filename"`).
    #[serde(default = "default_filename_field")]
    pub filename_field: String,
}

/// Default `rows_count_field`.
fn default_rows_count_field() -> String {
    "rows_count".to_string()
}

/// Default `filename_field`.
fn default_filename_field() -> String {
    "filename".to_string()
}

impl NodeSpec for GetFilesRecordsCount {
    const TYPE: &'static str = "get_files_records_count";
    const CATEGORY: Category = Category::Input;
    const ICON: &'static str = "hash";
    type Config = GetFilesRecordsCountConfig;
    const DESCRIPTION: &'static str = "Counts the number of lines/records in one or more files and emits per-file or aggregated counts.";
    const EXAMPLE: &'static str = r#"- id: count_lines
  type: get_files_records_count
  files:
    - data/orders.csv
  per_file: true
"#;

    /// Validates non-empty `files` list.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        if config.files.is_empty() {
            return Err(
                Diagnostic::error("`files` must contain at least one path or pattern.")
                    .at_path(KeyPath::root().key("files")),
            );
        }
        Ok(Box::new(Runner { config }))
    }
}

/// Expands a literal path or simple `*` / `?` glob after variable substitution.
fn resolve_files(io: &NodeIo, patterns: &[String]) -> Result<Vec<PathBuf>, Diagnostic> {
    let mut out = Vec::new();
    for raw in patterns {
        let candidate = PathBuf::from(io.vars.place(raw, None)?.shown());
        if candidate.is_file() {
            out.push(candidate);
            continue;
        }
        // Glob expansion inside the parent directory.
        let parent = candidate.parent().unwrap_or_else(|| Path::new("."));
        let pat_name = candidate.file_name().and_then(|s| s.to_str()).unwrap_or("");
        if !parent.is_dir() || pat_name.is_empty() {
            return Err(Diagnostic::error(format!(
                "File not found: \"{}\".",
                candidate.display()
            )));
        }
        let matcher = GlobBuilder::new(pat_name)
            .build()
            .map_err(|e| Diagnostic::error(format!("Invalid glob \"{raw}\": {e}")))?
            .compile_matcher();
        let mut matched = Vec::new();
        for entry in std::fs::read_dir(parent)
            .map_err(|e| Diagnostic::error(format!("Cannot read {}: {e}", parent.display())))?
        {
            let entry = entry.map_err(|e| Diagnostic::error(e.to_string()))?;
            let path = entry.path();
            if path.is_file()
                && let Some(name) = path.file_name().and_then(|s| s.to_str())
                && matcher.is_match(name)
            {
                matched.push(path);
            }
        }
        matched.sort();
        out.extend(matched);
    }
    Ok(out)
}

/// Counts newline-delimited lines in `path` without loading the whole file.
fn count_lines(path: &Path) -> Result<i64, Diagnostic> {
    let file = std::fs::File::open(path)
        .map_err(|e| Diagnostic::error(format!("Cannot open {}: {e}", path.display())))?;
    let mut reader = BufReader::new(file);
    let mut buf = Vec::new();
    let mut count = 0i64;
    loop {
        buf.clear();
        let n = reader
            .read_until(b'\n', &mut buf)
            .map_err(|e| Diagnostic::error(format!("Cannot read {}: {e}", path.display())))?;
        if n == 0 {
            break;
        }
        count += 1;
    }
    Ok(count)
}

/// Runnable `get_files_records_count` node.
struct Runner {
    /// Validated config.
    config: GetFilesRecordsCountConfig,
}

impl Node for Runner {
    /// Counts lines across matched files and emits the result batch.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let paths = resolve_files(&io, &self.config.files)?;
            let mut per_file_counts = Vec::with_capacity(paths.len());
            for p in &paths {
                if io.env.cancel.is_cancelled() {
                    return Ok(());
                }
                per_file_counts.push((p.display().to_string(), count_lines(p)?));
            }

            let mut fields = Vec::new();
            let mut cols: Vec<ArrayRef> = Vec::new();

            if self.config.per_file {
                fields.push(Field::new(
                    &self.config.filename_field,
                    DataType::Utf8,
                    false,
                ));
                fields.push(Field::new(
                    &self.config.rows_count_field,
                    DataType::Int64,
                    false,
                ));
                let mut f_b = StringBuilder::new();
                let mut r_b = Int64Builder::new();
                for (name, cnt) in &per_file_counts {
                    f_b.append_value(name);
                    r_b.append_value(*cnt);
                }
                cols.push(Arc::new(f_b.finish()));
                cols.push(Arc::new(r_b.finish()));
                if let Some(fc) = &self.config.files_count_field {
                    fields.push(Field::new(fc, DataType::Int64, false));
                    let mut fc_b = Int64Builder::new();
                    for _ in &per_file_counts {
                        fc_b.append_value(per_file_counts.len() as i64);
                    }
                    cols.push(Arc::new(fc_b.finish()));
                }
            } else {
                let total: i64 = per_file_counts.iter().map(|(_, c)| *c).sum();
                fields.push(Field::new(
                    &self.config.rows_count_field,
                    DataType::Int64,
                    false,
                ));
                let mut r_b = Int64Builder::new();
                r_b.append_value(total);
                cols.push(Arc::new(r_b.finish()));
                if let Some(fc) = &self.config.files_count_field {
                    fields.push(Field::new(fc, DataType::Int64, false));
                    let mut fc_b = Int64Builder::new();
                    fc_b.append_value(per_file_counts.len() as i64);
                    cols.push(Arc::new(fc_b.finish()));
                }
            }

            let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), cols).map_err(|e| {
                Diagnostic::error("Failed to build row count batch.").with_detail(e.to_string())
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
    use arrow_array::{Int64Array, StringArray};
    use serde_json::json;

    #[tokio::test]
    async fn counts_lines_per_file_and_aggregated() {
        let dir = tempfile::tempdir().expect("tmp");
        let a = dir.path().join("a.csv");
        let b = dir.path().join("b.csv");
        std::fs::write(&a, "id,name\n1,Alice\n2,Bob\n").expect("write a");
        std::fs::write(&b, "id,name\n3,Cara\n").expect("write b");

        let pattern = dir.path().join("*.csv").display().to_string();
        let cfg_agg: GetFilesRecordsCountConfig = config(json!({
            "files": [pattern.clone()],
            "files_count_field": "files_count"
        }));
        let out_agg = collect(GetFilesRecordsCount::build(cfg_agg).expect("build"), vec![])
            .await
            .expect("run");
        assert_eq!(
            out_agg[0]
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("i64")
                .value(0),
            5
        );
        assert_eq!(
            out_agg[0]
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("i64")
                .value(0),
            2
        );

        let cfg_per: GetFilesRecordsCountConfig = config(json!({
            "files": [pattern],
            "per_file": true
        }));
        let out_per = collect(GetFilesRecordsCount::build(cfg_per).expect("build"), vec![])
            .await
            .expect("run");
        assert_eq!(out_per[0].num_rows(), 2);
        let names = out_per[0]
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("str");
        assert!(names.value(0).ends_with("a.csv"));
        assert!(names.value(1).ends_with("b.csv"));
    }
}
