//! `evaluate_files_metrics` task: evaluates the total count or byte size of
//! matching files against a threshold condition.
//!
//! ```yaml
//! - id: check_batch_size
//!   type: evaluate_files_metrics
//!   paths: ["in/*.csv"]
//!   metric: count                 # count (default) or size (bytes)
//!   op: ge                        # eq, ne, lt, le, gt, ge, between
//!   value: 1
//! ```

use std::path::Path;

use globset::GlobBuilder;
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use super::handed_on;
use crate::registry::{Category, TaskSpec};
use crate::vfs::Place;
use crate::workflow::{Task, TaskContext, TaskFuture};

/// `evaluate_files_metrics`: checks file count or total byte size.
pub struct EvaluateFilesMetrics;

/// Metric evaluated over matched files.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum FileMetric {
    /// Total number of matched files (default).
    #[default]
    Count,
    /// Total size of matched files in bytes.
    Size,
}

/// Comparison operator applied to the evaluated metric.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum MetricOp {
    /// Equal (`actual == value`).
    Eq,
    /// Not equal (`actual != value`).
    Ne,
    /// Less than (`actual < value`).
    Lt,
    /// Less than or equal (`actual <= value`).
    Le,
    /// Greater than (`actual > value`).
    Gt,
    /// Greater than or equal (`actual >= value`).
    Ge,
    /// Inclusive range (`value <= actual <= max_value`).
    Between,
}

/// Config of [`EvaluateFilesMetrics`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct EvaluateFilesMetricsConfig {
    /// File paths, folders, or glob patterns to measure.
    pub paths: Vec<String>,
    /// Recursively include files inside subfolders (default `false`).
    #[serde(default)]
    pub include_subfolders: bool,
    /// Metric to compute (`count` or `size`, default `count`).
    #[serde(default)]
    pub metric: FileMetric,
    /// Comparison operator (`eq`, `ne`, `lt`, `le`, `gt`, `ge`, `between`).
    pub op: MetricOp,
    /// Target value (or lower bound for `between`).
    pub value: u64,
    /// Upper bound required when `op` is `between`.
    #[serde(default)]
    pub max_value: Option<u64>,
}

impl TaskSpec for EvaluateFilesMetrics {
    const TYPE: &'static str = "evaluate_files_metrics";
    const CATEGORY: Category = Category::Conditions;
    const ICON: &'static str = "gauge";
    type Config = EvaluateFilesMetricsConfig;
    const DESCRIPTION: &'static str =
        "Evaluates total file count or total byte size against a condition.";
    const EXAMPLE: &'static str = r#"- id: check_batch_size
  type: evaluate_files_metrics
  paths: ["in/*.csv"]
  metric: count
  op: ge
  value: 1
"#;

    /// Validates paths and `between` bounds.
    fn build(c: Self::Config) -> Result<Box<dyn Task>, Diagnostic> {
        if c.paths.is_empty() {
            return Err(Diagnostic::error(
                "\"paths\" needs at least one file, folder, or pattern.",
            )
            .at_path(KeyPath::root().key("paths")));
        }
        for (i, p) in c.paths.iter().enumerate() {
            if p.trim().is_empty() {
                return Err(Diagnostic::error("Path entry can't be empty.")
                    .at_path(KeyPath::root().key("paths").index(i)));
            }
        }
        if c.op == MetricOp::Between {
            let Some(max_v) = c.max_value else {
                return Err(Diagnostic::error(
                    "\"max_value\" is required when \"op\" is \"between\".",
                )
                .at_path(KeyPath::root().key("max_value")));
            };
            if c.value > max_v {
                return Err(
                    Diagnostic::error("\"value\" must not exceed \"max_value\".")
                        .at_path(KeyPath::root().key("value")),
                );
            }
        }
        Ok(Box::new(Evaluator(c)))
    }
}

/// Runnable [`EvaluateFilesMetrics`].
struct Evaluator(EvaluateFilesMetricsConfig);

impl Task for Evaluator {
    /// Measures matched files and succeeds only when the configured condition holds.
    fn run(&self, cx: TaskContext) -> TaskFuture {
        let paths = self.0.paths.clone();
        let recursive = self.0.include_subfolders;
        let metric = self.0.metric;
        let op = self.0.op;
        let value = self.0.value;
        let max_value = self.0.max_value;

        Box::pin(async move {
            let mut count: u64 = 0;
            let mut size: u64 = 0;
            for raw in &paths {
                let place = cx.vars.place(raw, None)?;
                let Place::Local(p) = place else {
                    return Err(Diagnostic::error(
                        "\"evaluate_files_metrics\" requires local file paths.",
                    ));
                };
                collect_metrics(&p, recursive, &mut count, &mut size)?;
            }

            let actual = match metric {
                FileMetric::Count => count,
                FileMetric::Size => size,
            };
            let ok = match op {
                MetricOp::Eq => actual == value,
                MetricOp::Ne => actual != value,
                MetricOp::Lt => actual < value,
                MetricOp::Le => actual <= value,
                MetricOp::Gt => actual > value,
                MetricOp::Ge => actual >= value,
                MetricOp::Between => actual >= value && actual <= max_value.unwrap_or(value),
            };
            if !ok {
                let label = match metric {
                    FileMetric::Count => "file count",
                    FileMetric::Size => "total file size (bytes)",
                };
                return Err(Diagnostic::error(format!(
                    "File metric condition failed: {label} is {actual}."
                )));
            }
            Ok(handed_on(&cx))
        })
    }
}

/// Accumulates file count and byte size for a local path (file, folder, or filename glob).
fn collect_metrics(
    path: &Path,
    recursive: bool,
    count: &mut u64,
    size: &mut u64,
) -> Result<(), Diagnostic> {
    let fname = path.file_name().and_then(|n| n.to_str()).unwrap_or("");
    let is_glob = fname.contains(['*', '?', '[', '{']);
    if is_glob {
        let parent = path.parent().unwrap_or_else(|| Path::new("."));
        if !parent.exists() {
            return Ok(());
        }
        let matcher = GlobBuilder::new(fname)
            .literal_separator(true)
            .build()
            .map_err(|e| {
                Diagnostic::error(format!("Invalid glob pattern \"{fname}\"."))
                    .with_detail(e.to_string())
            })?
            .compile_matcher();
        walk_dir(parent, Some(&matcher), recursive, count, size)
    } else if !path.exists() {
        Ok(())
    } else if path.is_file() {
        let meta = std::fs::metadata(path).map_err(|e| {
            Diagnostic::error(format!("Could not stat \"{}\".", path.display()))
                .with_detail(e.to_string())
        })?;
        *count += 1;
        *size += meta.len();
        Ok(())
    } else if path.is_dir() {
        walk_dir(path, None, recursive, count, size)
    } else {
        Ok(())
    }
}

/// Walks `dir`, summing matching files into `count` and `size`.
fn walk_dir(
    dir: &Path,
    matcher: Option<&globset::GlobMatcher>,
    recursive: bool,
    count: &mut u64,
    size: &mut u64,
) -> Result<(), Diagnostic> {
    let entries = std::fs::read_dir(dir).map_err(|e| {
        Diagnostic::error(format!("Could not read folder \"{}\".", dir.display()))
            .with_detail(e.to_string())
    })?;
    for entry in entries {
        let entry = entry.map_err(|e| {
            Diagnostic::error(format!("Could not read entry in \"{}\".", dir.display()))
                .with_detail(e.to_string())
        })?;
        let p = entry.path();
        if p.is_dir() {
            if recursive {
                walk_dir(&p, matcher, recursive, count, size)?;
            }
        } else if p.is_file() {
            let matched = match matcher {
                None => true,
                Some(m) => p
                    .file_name()
                    .and_then(|n| n.to_str())
                    .is_some_and(|n| m.is_match(n)),
            };
            if matched {
                let meta = entry.metadata().map_err(|e| {
                    Diagnostic::error(format!("Could not stat \"{}\".", p.display()))
                        .with_detail(e.to_string())
                })?;
                *count += 1;
                *size += meta.len();
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::report::RunStatus;
    use crate::tasks::testing::{error, project, run};

    /// Config validation catches empty paths and bad `between` bounds.
    #[test]
    fn checks_config() {
        let (_, p) = error::<EvaluateFilesMetrics>(json!({
            "paths": [], "op": "ge", "value": 1
        }));
        assert_eq!(p, "paths");
        let (_, p) = error::<EvaluateFilesMetrics>(json!({
            "paths": ["a"], "op": "between", "value": 5
        }));
        assert_eq!(p, "max_value");
        let (_, p) = error::<EvaluateFilesMetrics>(json!({
            "paths": ["a"], "op": "between", "value": 10, "max_value": 5
        }));
        assert_eq!(p, "value");
    }

    /// Evaluates file count and total byte size on local files and globs.
    #[tokio::test]
    async fn evaluates_count_and_size() {
        let dir = project("files_metrics", &[]);
        let data = dir.join("data");
        std::fs::create_dir_all(&data).expect("mkdir");
        std::fs::write(data.join("a.csv"), "12345").expect("write");
        std::fs::write(data.join("b.csv"), "67890").expect("write");

        let ok_cnt = run(
            &dir,
            "{ id: t, type: evaluate_files_metrics, paths: ['data/*.csv'], metric: count, op: eq, value: 2 }",
        )
        .await;
        assert_eq!(ok_cnt.status, RunStatus::Succeeded);

        let ok_size = run(
            &dir,
            "{ id: t, type: evaluate_files_metrics, paths: ['data/*.csv'], metric: size, op: between, value: 8, max_value: 12 }",
        )
        .await;
        assert_eq!(ok_size.status, RunStatus::Succeeded);

        let fail = run(
            &dir,
            "{ id: t, type: evaluate_files_metrics, paths: ['data/*.csv'], metric: count, op: gt, value: 5 }",
        )
        .await;
        assert_eq!(fail.status, RunStatus::Failed);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
