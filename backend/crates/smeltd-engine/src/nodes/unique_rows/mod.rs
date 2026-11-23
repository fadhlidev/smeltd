//! Unique rows: drop records whose key fields repeat an earlier record's.
//!
//! - `unique_rows_sorted` compares each record with the one before it, so
//!   it needs input sorted (or at least grouped) on the key fields. It holds
//!   one key, whatever the input size, and can count the duplicates.
//! - `unique_rows_hash` remembers every key seen, so any order works and
//!   the first record of each key is kept. It holds every distinct key in
//!   memory (the key fields only, not whole records).
//!
//! ```yaml
//! - id: one_per_customer
//!   type: unique_rows_sorted
//!   fields: [customer_id]     # default: every field
//!   count_field: orders       # optional: how many records each kept one stands for
//!   reject_duplicates: true   # optional: send duplicates to the error link
//!
//! - id: first_order
//!   type: unique_rows_hash
//!   fields: [customer_id]
//!   reject_duplicates: false
//! ```
//!
//! Keys compare by value: nulls equal nulls, text is case-sensitive.

mod hash;
mod sorted;
#[cfg(test)]
mod tests;

use arrow_schema::{DataType, Field};
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath, ValueType};

use super::append::{Appender, NewField};
use super::keys::{KeyRows, check_names};
use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};
use crate::types;

/// Rejection code of a duplicate sent to the error link.
pub const DUPLICATE: &str = "duplicate";

/// Node type marker for [`UniqueRowsSortedConfig`].
pub struct UniqueRowsSorted;

/// Config of [`UniqueRowsSorted`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct UniqueRowsSortedConfig {
    /// Fields that make a record unique. Default: every field.
    #[serde(default)]
    #[schemars(extend("x-smeltd-widget" = "fields"))]
    pub fields: Option<Vec<String>>,
    /// New field holding how many records (itself included) each kept
    /// record stands for.
    #[serde(default)]
    pub count_field: Option<String>,
    /// Send duplicates to the error link instead of dropping them.
    #[serde(default)]
    pub reject_duplicates: bool,
}

impl NodeSpec for UniqueRowsSorted {
    const TYPE: &'static str = "unique_rows_sorted";
    const CATEGORY: Category = Category::Transform;
    const ICON: &'static str = "copy-minus";
    type Config = UniqueRowsSortedConfig;
    const DESCRIPTION: &'static str = "Drops records whose key fields repeat the record before them, so input must be sorted (or grouped) on the keys. Holds one key whatever the input size and can count the duplicates.";
    const EXAMPLE: &'static str = r#"- id: one_per_customer
  type: unique_rows_sorted
  fields: [customer_id]     # default: every field
  count_field: orders       # optional: how many records each kept one stands for
  reject_duplicates: true   # optional: send duplicates to the error link
"#;
    // Copies would each see part of a run of equal keys and keep one each.
    const SINGLE_COPY: bool = true;

    /// Checks the key list and the count field name.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        let keys = key_rows(config.fields)?;
        let count = config.count_field.map(count_field).transpose()?;
        Ok(Box::new(sorted::Dedup::new(
            keys,
            count,
            config.reject_duplicates,
        )))
    }
}

/// Node type marker for [`UniqueRowsHashConfig`].
pub struct UniqueRowsHash;

/// Config of [`UniqueRowsHash`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct UniqueRowsHashConfig {
    /// Fields that make a record unique. Default: every field.
    #[serde(default)]
    #[schemars(extend("x-smeltd-widget" = "fields"))]
    pub fields: Option<Vec<String>>,
    /// Send duplicates to the error link instead of dropping them.
    #[serde(default)]
    pub reject_duplicates: bool,
}

impl NodeSpec for UniqueRowsHash {
    const TYPE: &'static str = "unique_rows_hash";
    const CATEGORY: Category = Category::Transform;
    const ICON: &'static str = "copy-minus";
    type Config = UniqueRowsHashConfig;
    const DESCRIPTION: &'static str = "Drops records whose key fields repeat any earlier record's, in any order, keeping the first one. Holds every distinct key in memory.";
    const EXAMPLE: &'static str = r#"- id: first_order
  type: unique_rows_hash
  fields: [customer_id]
  reject_duplicates: false
"#;
    // Copies would each remember their own keys and keep a key once each.
    const SINGLE_COPY: bool = true;

    /// Checks the key list.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        let keys = key_rows(config.fields)?;
        Ok(Box::new(hash::Seen::new(keys, config.reject_duplicates)))
    }
}

/// Key encoder for the configured `fields` (every field when absent).
///
/// # Errors
/// An empty list or a field listed twice.
fn key_rows(fields: Option<Vec<String>>) -> Result<KeyRows, Diagnostic> {
    let at = KeyPath::root().key("fields");
    if let Some(names) = &fields {
        check_names(names, &at)?;
    }
    Ok(KeyRows::new(fields, at))
}

/// Appender of the count field `name`.
///
/// # Errors
/// A blank name.
fn count_field(name: String) -> Result<Appender, Diagnostic> {
    let at = KeyPath::root().key("count_field");
    if name.trim().is_empty() {
        return Err(Diagnostic::error("The count field needs a name.").at_path(at));
    }
    let meta = types::field(&name, ValueType::Integer, None);
    let field = Field::new(&name, DataType::Int64, false).with_metadata(meta.metadata().clone());
    Ok(Appender::new(vec![NewField { field, at }]))
}

/// Shared runner shape: reads every batch and hands it to `step`, then
/// calls `finish`. Stops early when nobody listens any more.
pub(crate) trait Unique: Send + 'static {
    /// Handles one batch. Returns `false` when the output stopped listening.
    fn step(
        &mut self,
        io: &mut NodeIo,
        batch: arrow_array::RecordBatch,
    ) -> impl Future<Output = Result<bool, Diagnostic>> + Send;

    /// Sends whatever is still held once the input ends.
    fn finish(&mut self, io: &mut NodeIo) -> impl Future<Output = Result<(), Diagnostic>> + Send;
}

/// Runs `u` over every incoming batch.
fn run_unique<U: Unique>(mut u: U, mut io: NodeIo) -> NodeFuture {
    Box::pin(async move {
        while let Some(batch) = io.input.recv().await {
            if batch.num_rows() > 0 && !u.step(&mut io, batch).await? {
                return Ok(());
            }
        }
        u.finish(&mut io).await
    })
}

impl Node for sorted::Dedup {
    /// Keeps the first record of every run of equal keys.
    fn run(self: Box<Self>, io: NodeIo) -> NodeFuture {
        run_unique(*self, io)
    }
}

impl Node for hash::Seen {
    /// Keeps the first record of every key.
    fn run(self: Box<Self>, io: NodeIo) -> NodeFuture {
        run_unique(*self, io)
    }
}
