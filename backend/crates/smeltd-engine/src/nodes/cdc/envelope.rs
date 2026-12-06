//! Debezium-compatible CDC record envelope and Arrow batch builder shared by
//! `postgres_cdc` and `mysql_cdc`.

use std::sync::Arc;

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use smeltd_core::Diagnostic;

use crate::nodes::file_read::arrow_problem;

/// Debezium-compatible CDC operation code.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum CdcOp {
    /// Initial snapshot read (`"r"`).
    #[serde(rename = "r")]
    Read,
    /// Row insert (`"c"`).
    #[serde(rename = "c")]
    Create,
    /// Row update (`"u"`).
    #[serde(rename = "u")]
    Update,
    /// Row delete (`"d"`).
    #[serde(rename = "d")]
    Delete,
}

impl CdcOp {
    /// Returns the single-character Debezium op string (`"r"`, `"c"`, `"u"`, `"d"`).
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Read => "r",
            Self::Create => "c",
            Self::Update => "u",
            Self::Delete => "d",
        }
    }
}

/// Source metadata block inside a Debezium-compatible CDC envelope.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CdcSource {
    /// Connector identifier (`"postgresql"` or `"mysql"`).
    pub connector: String,
    /// Database name.
    pub db: String,
    /// Schema name (PostgreSQL schema or empty for MySQL).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schema: Option<String>,
    /// Table name.
    pub table: String,
    /// Event timestamp in milliseconds since Unix epoch.
    pub ts_ms: i64,
    /// PostgreSQL LSN (when `connector == "postgresql"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lsn: Option<String>,
    /// MySQL binlog filename (when `connector == "mysql"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub file: Option<String>,
    /// MySQL binlog byte position (when `connector == "mysql"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pos: Option<u64>,
}

/// One Debezium-compatible change event.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CdcEvent {
    /// Operation type (`"r"`, `"c"`, `"u"`, `"d"`).
    pub op: CdcOp,
    /// Row values before the change (populated for `u` when available and `d`).
    pub before: Option<Map<String, Value>>,
    /// Row values after the change (populated for `r`, `c`, `u`).
    pub after: Option<Map<String, Value>>,
    /// Source database and log-position metadata.
    pub source: CdcSource,
    /// Capture timestamp in milliseconds since Unix epoch.
    pub ts_ms: i64,
}

/// Returns the Arrow [`Schema`] emitted by `postgres_cdc` and `mysql_cdc`.
pub(crate) fn cdc_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("op", DataType::Utf8, false),
        Field::new("table", DataType::Utf8, false),
        Field::new("before", DataType::Utf8, true),
        Field::new("after", DataType::Utf8, true),
        Field::new("source", DataType::Utf8, false),
        Field::new("ts_ms", DataType::Int64, false),
        Field::new("envelope", DataType::Utf8, false),
    ]))
}

/// Encodes a slice of [`CdcEvent`]s into an Arrow [`RecordBatch`] matching [`cdc_schema`].
pub(crate) fn events_to_batch(
    schema: &Arc<Schema>,
    events: &[CdcEvent],
) -> Result<RecordBatch, Diagnostic> {
    let ops: Vec<&str> = events.iter().map(|e| e.op.as_str()).collect();
    let tables: Vec<&str> = events.iter().map(|e| e.source.table.as_str()).collect();
    let befores: Vec<Option<String>> = events
        .iter()
        .map(|e| {
            e.before
                .as_ref()
                .map(|m| serde_json::to_string(m).unwrap_or_default())
        })
        .collect();
    let afters: Vec<Option<String>> = events
        .iter()
        .map(|e| {
            e.after
                .as_ref()
                .map(|m| serde_json::to_string(m).unwrap_or_default())
        })
        .collect();
    let sources: Vec<String> = events
        .iter()
        .map(|e| serde_json::to_string(&e.source).unwrap_or_default())
        .collect();
    let ts_ms: Vec<i64> = events.iter().map(|e| e.ts_ms).collect();
    let envelopes: Vec<String> = events
        .iter()
        .map(|e| serde_json::to_string(e).unwrap_or_default())
        .collect();

    let cols: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from(ops)),
        Arc::new(StringArray::from(tables)),
        Arc::new(StringArray::from(befores)),
        Arc::new(StringArray::from(afters)),
        Arc::new(StringArray::from(sources)),
        Arc::new(Int64Array::from(ts_ms)),
        Arc::new(StringArray::from(envelopes)),
    ];
    RecordBatch::try_new(Arc::clone(schema), cols).map_err(arrow_problem)
}
