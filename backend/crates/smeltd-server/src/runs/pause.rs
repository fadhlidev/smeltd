//! A run held at a breakpoint, as the API shows it: where it stopped and
//! the records that matched, for `GET /runs/{id}` and the `paused` event.

use serde::Serialize;
use serde_json::Value;
use smeltd_engine::debug::Pause;
use utoipa::ToSchema;

use super::preview::{Column, columns, records};

/// Most matching records a pause shows.
pub const SHOW_MAX: usize = 100;

/// Where a run is paused and what made it stop.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct Paused {
    /// Node that is about to send the records.
    pub step: String,
    /// Its output port, absent for its single output.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub port: Option<String>,
    /// How many records of the batch matched the condition.
    pub matched: usize,
    /// Fields of the records.
    pub columns: Vec<Column>,
    /// The first [`SHOW_MAX`] matching records, one JSON object each.
    #[schema(value_type = Vec<Object>)]
    pub records: Vec<Value>,
}

impl Paused {
    /// The API form of `p`. Records that can't be encoded are left out
    /// (with a warning) rather than hiding the pause.
    pub fn of(p: &Pause) -> Self {
        let shown = p.records.slice(0, p.records.num_rows().min(SHOW_MAX));
        let batches = [shown];
        let records = records(&batches).unwrap_or_else(|e| {
            tracing::warn!(error = %e.message, "can't show the paused records");
            Vec::new()
        });
        Self {
            step: p.step.clone(),
            port: p.port.clone(),
            matched: p.records.num_rows(),
            columns: columns(&batches),
            records,
        }
    }
}
