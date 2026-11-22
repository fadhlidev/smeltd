//! `write_to_log`: writes every record to the run log, one line per record
//! (`name=value` pairs), and passes the records on unchanged.

use arrow_array::RecordBatch;
use arrow_cast::display::{ArrayFormatter, FormatOptions};
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::Diagnostic;

use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};

/// Node type marker.
pub struct WriteToLog;

/// Config of [`WriteToLog`].
#[derive(Debug, Default, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct WriteToLogConfig {
    /// Log level of the lines.
    #[serde(default)]
    pub level: LogLevel,
}

/// Log level of a line.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum LogLevel {
    /// Something failed.
    Error,
    /// Something looks wrong.
    Warn,
    /// Normal output.
    #[default]
    Info,
    /// Detail for troubleshooting.
    Debug,
}

impl NodeSpec for WriteToLog {
    const TYPE: &'static str = "write_to_log";
    const CATEGORY: Category = Category::Utility;
    const ICON: &'static str = "scroll-text";
    type Config = WriteToLogConfig;
    const DESCRIPTION: &'static str = "Writes every record to the run log, one line per record (`name=value` pairs), and passes the records on unchanged.";
    const EXAMPLE: &'static str = r#"- id: log
  type: write_to_log
  level: info                   # error, warn, info (default) or debug
"#;

    /// Nothing to check beyond the config shape.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        Ok(Box::new(Logger {
            level: config.level,
        }))
    }
}

/// Runnable [`WriteToLog`].
struct Logger {
    /// Level of every line.
    level: LogLevel,
}

impl Node for Logger {
    /// Logs each batch, then forwards it.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            // Formatting is the costly part, so skip it when the level is off.
            let on = enabled(self.level);
            while let Some(batch) = io.input.recv().await {
                if on {
                    for line in lines(&batch).map_err(|e| {
                        Diagnostic::error("A record could not be written to the log.")
                            .with_detail(e.to_string())
                    })? {
                        emit(self.level, &io.step, &line);
                    }
                }
                if !io.output.send(batch).await {
                    break;
                }
            }
            Ok(())
        })
    }
}

/// One `name=value name=value` line per record. Nulls show as `null`.
fn lines(batch: &RecordBatch) -> Result<Vec<String>, arrow_schema::ArrowError> {
    let options = FormatOptions::default().with_null("null");
    let formatters = batch
        .columns()
        .iter()
        .map(|c| ArrayFormatter::try_new(c.as_ref(), &options))
        .collect::<Result<Vec<_>, _>>()?;
    let schema = batch.schema_ref();
    (0..batch.num_rows())
        .map(|row| {
            let mut line = String::new();
            for (f, field) in formatters.iter().zip(schema.fields()) {
                if !line.is_empty() {
                    line.push(' ');
                }
                line.push_str(field.name());
                line.push('=');
                line.push_str(&f.value(row).try_to_string()?);
            }
            Ok(line)
        })
        .collect()
}

/// Whether the log subscriber keeps lines at `level` from this node.
fn enabled(level: LogLevel) -> bool {
    match level {
        LogLevel::Error => tracing::enabled!(tracing::Level::ERROR),
        LogLevel::Warn => tracing::enabled!(tracing::Level::WARN),
        LogLevel::Info => tracing::enabled!(tracing::Level::INFO),
        LogLevel::Debug => tracing::enabled!(tracing::Level::DEBUG),
    }
}

/// Writes one line at `level`, tagged with the node id.
fn emit(level: LogLevel, step: &str, line: &str) {
    match level {
        LogLevel::Error => tracing::error!(step, "{line}"),
        LogLevel::Warn => tracing::warn!(step, "{line}"),
        LogLevel::Info => tracing::info!(step, "{line}"),
        LogLevel::Debug => tracing::debug!(step, "{line}"),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{ArrayRef, Int64Array, StringArray};
    use serde_json::json;

    use super::*;
    use crate::nodes::testing::{collect, config};

    /// Two-row batch with a text and a nullable integer column.
    fn batch() -> RecordBatch {
        let s: ArrayRef = Arc::new(StringArray::from(vec!["a b", "c"]));
        let n: ArrayRef = Arc::new(Int64Array::from(vec![Some(1), None]));
        RecordBatch::try_from_iter([("s", s), ("n", n)]).expect("batch")
    }

    /// Each record becomes one `name=value` line.
    #[test]
    fn formats_records() {
        assert_eq!(lines(&batch()).expect("lines"), ["s=a b n=1", "s=c n=null"]);
    }

    /// Records pass through unchanged at every level, logged when the level
    /// is on (each line inside the node's span) and skipped when it is off.
    #[test]
    fn passes_records_on() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("runtime");
        for (level, logged) in [("error", 4), ("warn", 4), ("info", 0), ("debug", 0)] {
            let node = WriteToLog::build(config(json!({ "level": level }))).expect("build");
            let (out, lines) = crate::test_log::capture(tracing::Level::WARN, || {
                rt.block_on(collect(node, vec![batch(), batch()]))
            });
            let out = out.expect("run");
            assert_eq!(out.len(), 2);
            assert_eq!(out[0], batch());
            assert_eq!(lines.len(), logged, "{level}: {lines:?}");
        }
    }

    /// An unknown level is a config error with a hint.
    #[test]
    fn rejects_unknown_level() {
        let r = crate::registry::Registry::builtin();
        let cfg = serde_json::from_value(json!({ "level": "inf" })).expect("map");
        let d = r
            .check_node_config("log", "write_to_log", &cfg)
            .expect_err("bad");
        assert!(d.summary.starts_with("Node \"log\": "), "{d:?}");
    }
}
