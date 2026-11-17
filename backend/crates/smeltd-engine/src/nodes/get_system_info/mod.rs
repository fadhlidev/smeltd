//! `get_system_info`: fields holding facts about the machine and the moment
//! the node started.
//!
//! ```yaml
//! - id: info
//!   type: get_system_info
//!   config:
//!     fields:
//!       - { name: loaded_at, info: now }
//!       - { name: host, info: host_name }
//! ```
//!
//! Without incoming links the node sends one record; otherwise it appends the
//! fields to every incoming record. Values are read once, when the node
//! starts, so every record of a run carries the same ones. Facts about the
//! run itself (`${run.id}`, `${run.started}`, `${env.name}`) are variables:
//! use them in `add_constants`.

mod info;
#[cfg(test)]
mod tests;

use std::collections::HashSet;

use arrow_array::{ArrayRef, RecordBatch, RecordBatchOptions};
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use super::append::{Appender, NewField};
use super::constant::ConstantField;
use crate::pipeline::{BATCH_ROWS, Node, NodeFuture, NodeIo};
use crate::registry::NodeSpec;
pub use info::SystemInfo;

/// Node type marker.
pub struct GetSystemInfo;

/// Config of [`GetSystemInfo`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct GetSystemInfoConfig {
    /// Fields to add, in order.
    pub fields: Vec<InfoField>,
}

/// One field and the fact it holds.
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct InfoField {
    /// Field name.
    pub name: String,
    /// Which fact.
    pub info: SystemInfo,
}

impl NodeSpec for GetSystemInfo {
    const TYPE: &'static str = "get_system_info";
    type Config = GetSystemInfoConfig;

    /// Checks names; values are read when the node starts.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        let root = KeyPath::root().key("fields");
        if config.fields.is_empty() {
            return Err(Diagnostic::error("Add at least one field.").at_path(root));
        }
        let mut seen = HashSet::new();
        for (i, f) in config.fields.iter().enumerate() {
            let at = root.clone().index(i).key("name");
            if f.name.trim().is_empty() {
                return Err(Diagnostic::error("A field needs a name.").at_path(at));
            }
            if !seen.insert(f.name.as_str()) {
                return Err(Diagnostic::error(format!(
                    "\"{}\" is added twice. Each field needs its own name.",
                    f.name
                ))
                .at_path(at));
            }
        }
        Ok(Box::new(Runner { config }))
    }
}

/// Runnable [`GetSystemInfo`].
struct Runner {
    /// Checked config.
    config: GetSystemInfoConfig,
}

/// The facts read at start, as constant fields.
struct Facts {
    /// One constant per configured field.
    constants: Vec<ConstantField>,
    /// Each constant repeated as many times as the largest batch seen.
    columns: Vec<ArrayRef>,
    /// Appends them after the incoming fields.
    appender: Appender,
}

impl Facts {
    /// Reads every fact now and prepares [`BATCH_ROWS`]-long columns.
    ///
    /// # Errors
    /// A fact that doesn't fit its own type (a bug), at the field's path.
    fn read(fields: &[InfoField]) -> Result<Self, Diagnostic> {
        let now = chrono::Local::now().fixed_offset();
        let mut constants = Vec::with_capacity(fields.len());
        let mut columns = Vec::with_capacity(fields.len());
        let mut new = Vec::with_capacity(fields.len());
        for (i, f) in fields.iter().enumerate() {
            let at = KeyPath::root().key("fields").index(i);
            let c = ConstantField {
                name: f.name.clone(),
                ty: f.info.value_type(),
                value: f.info.value(now),
                format: Default::default(),
            };
            let (field, column) = c.column(BATCH_ROWS).map_err(|d| d.under(&at))?;
            new.push(NewField {
                field,
                at: at.key("name"),
            });
            constants.push(c);
            columns.push(column);
        }
        Ok(Self {
            constants,
            columns,
            appender: Appender::new(new),
        })
    }

    /// `batch` with the facts appended, sharing its columns.
    ///
    /// # Errors
    /// A field named like an incoming one.
    fn add(&mut self, batch: &RecordBatch) -> Result<RecordBatch, Diagnostic> {
        let rows = batch.num_rows();
        for (c, column) in self.constants.iter().zip(&mut self.columns) {
            if column.len() < rows {
                // Only for batches larger than usual; kept for the next ones.
                *column = c.column(rows)?.1;
            }
        }
        let sliced = self.columns.iter().map(|c| c.slice(0, rows));
        self.appender.append(batch, sliced.collect::<Vec<_>>())
    }
}

impl Node for Runner {
    /// Sends one record as a source, else appends the facts to every batch.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        let fields = self.config.fields;
        Box::pin(async move {
            let mut facts = Facts::read(&fields)?;
            if io.input.is_source() {
                let empty = RecordBatch::try_new_with_options(
                    std::sync::Arc::new(arrow_schema::Schema::empty()),
                    Vec::new(),
                    &RecordBatchOptions::new().with_row_count(Some(1)),
                )
                .map_err(|e| {
                    Diagnostic::error("The record could not be made.").with_detail(e.to_string())
                })?;
                io.output.send(facts.add(&empty)?).await;
                return Ok(());
            }
            while let Some(batch) = io.input.recv().await {
                if !io.output.send(facts.add(&batch)?).await {
                    break;
                }
            }
            Ok(())
        })
    }
}
