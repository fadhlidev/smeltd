//! `stream_lookup`: adds to each record the values of the record of another
//! stream (the `lookup` input) whose key fields match.
//!
//! ```yaml
//! - id: customer
//!   type: stream_lookup
//!   keys:                         # field = lookup field, every one must match
//!     - name: customer_id
//!       lookup: id                # default: the name
//!   values:                       # lookup fields added to the record
//!     - field: name
//!       name: customer_name       # default: the field
//!     - field: segment
//!   missing: keep                 # no match: keep (values null, default),
//!                                 # drop, or reject (error link)
//! ```
//!
//! The link carrying the lookup records is marked `input: lookup`; the
//! records to enrich come on the main input. The whole lookup stream is read
//! into memory first (keys and values only), then each record finds its
//! match by hash, a batch at a time. When several lookup records share a
//! key the first one to arrive wins. A null key matches nothing. Key
//! fields of both sides must have the same type. With no lookup records at
//! all the added fields have no known type and are left empty (null).
//!
//! One node feeding both inputs can stall the run when the main stream
//! fills its link before the lookup stream ends; feed them from separate
//! branches.

mod table;
#[cfg(test)]
mod tests;

use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use super::database_lookup::Missing;
use super::keys::check_names;
use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};
use table::Table;

/// Input name of the lookup stream.
const LOOKUP: &str = "lookup";

/// Node type marker.
pub struct StreamLookup;

/// One key pair.
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct KeyField {
    /// Field of the records to enrich.
    #[schemars(extend("x-smeltd-widget" = "field"))]
    pub name: String,
    /// Field of the lookup records; `name` when left out.
    #[serde(default)]
    pub lookup: Option<String>,
}

/// One lookup field added to the records.
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ValueField {
    /// Field of the lookup records.
    pub field: String,
    /// Name of the added field; `field` when left out.
    #[serde(default)]
    pub name: Option<String>,
}

/// Config of [`StreamLookup`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct StreamLookupConfig {
    /// Fields whose values must equal those of a lookup record.
    pub keys: Vec<KeyField>,
    /// Lookup fields added to the records.
    pub values: Vec<ValueField>,
    /// What happens to a record no lookup record matches.
    #[serde(default)]
    pub missing: Missing,
}

impl NodeSpec for StreamLookup {
    const TYPE: &'static str = "stream_lookup";
    const CATEGORY: Category = Category::Lookup;
    const ICON: &'static str = "search";
    type Config = StreamLookupConfig;
    const DESCRIPTION: &'static str = "Adds to each record the values of the record of another stream (the `lookup` input) whose key fields match.";
    const EXAMPLE: &'static str = r#"- id: customer
  type: stream_lookup
  keys:                         # field = lookup field, every one must match
    - name: customer_id
      lookup: id                # default: the name
  values:                       # lookup fields added to the record
    - field: name
      name: customer_name       # default: the field
    - field: segment
  missing: keep                 # no match: keep (values null, default),
                                # drop, or reject (error link)
"#;
    const INPUTS: &'static [&'static str] = &[LOOKUP];

    /// Checks the key and value lists; fields are checked against the
    /// records.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        let names: Vec<String> = config.keys.iter().map(|k| k.name.clone()).collect();
        check_names(&names, &KeyPath::root().key("keys"))?;
        let added: Vec<String> = config
            .values
            .iter()
            .map(|v| v.name.clone().unwrap_or_else(|| v.field.clone()))
            .collect();
        check_names(&added, &KeyPath::root().key("values"))?;
        Ok(Box::new(Lookup { config }))
    }
}

/// Runnable [`StreamLookup`].
struct Lookup {
    /// The checked config.
    config: StreamLookupConfig,
}

impl Node for Lookup {
    /// Reads the lookup stream, then enriches every record.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let lookup = io.info.take(LOOKUP);
            let mut table = Table::load(&self.config, lookup).await?;
            while let Some(batch) = io.input.recv().await {
                if !table.enrich(&mut io, &batch).await? {
                    break;
                }
            }
            Ok(())
        })
    }
}
