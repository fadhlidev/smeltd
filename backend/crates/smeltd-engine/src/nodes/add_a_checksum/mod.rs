//! `add_a_checksum`: adds a checksum of a few fields to every record.
//!
//! ```yaml
//! - id: fingerprint
//!   type: add_a_checksum
//!   target: row_hash
//!   fields: [customer_id, name, city]   # leave out for every field
//!   algorithm: sha256                   # crc32 | adler32 | md5 | sha1 | sha256
//! ```
//!
//! Each value is turned into bytes the way it is written as text elsewhere
//! (`42`, `2024-01-31`, `true`); binary values are taken as they are. The
//! bytes of the fields are joined with nothing in between and checksummed,
//! so the result is easy to work out again outside smeltd. Null counts as
//! empty text. `crc32` and `adler32` give a whole number, the others a
//! lowercase hex text.

mod sum;
#[cfg(test)]
mod tests;

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef, RecordBatch};
use arrow_cast::cast;
use arrow_schema::{DataType, Field, SchemaRef};
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath, ValueType};

use super::append::{Appender, NewField};
use crate::nodes::keys::find;
use crate::nodes::plan_cache::PlanCache;
use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};
use crate::types;
pub use sum::Algorithm;

/// Node type marker.
pub struct AddAChecksum;

/// Config of [`AddAChecksum`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct AddAChecksumConfig {
    /// Name of the new checksum field.
    pub target: String,
    /// Fields to checksum, in order. Leave out (or empty) for every incoming
    /// field, in the order they arrive. A field may appear more than once.
    #[serde(default)]
    #[schemars(extend("x-smeltd-widget" = "fields"))]
    pub fields: Vec<String>,
    /// Checksum to compute. Defaults to `sha256`.
    #[serde(default)]
    pub algorithm: Algorithm,
}

impl NodeSpec for AddAChecksum {
    const TYPE: &'static str = "add_a_checksum";
    const CATEGORY: Category = Category::Transform;
    const ICON: &'static str = "fingerprint";
    type Config = AddAChecksumConfig;
    const DESCRIPTION: &'static str = "Adds a checksum of some or all fields to every record: crc32 or adler32 as a whole number, md5, sha1 or sha256 as hex text.";
    const EXAMPLE: &'static str = r"- id: fingerprint
  type: add_a_checksum
  target: row_hash
  fields: [customer_id, name, city]   # leave out for every field
  algorithm: sha256                   # crc32 | adler32 | md5 | sha1 | sha256
";

    /// Checks names; fields and their types are checked per set of incoming
    /// fields.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        let root = KeyPath::root();
        if config.target.trim().is_empty() {
            return Err(Diagnostic::error("\"target\" can't be empty.").at_path(root.key("target")));
        }
        if let Some(i) = config.fields.iter().position(|f| f.trim().is_empty()) {
            return Err(Diagnostic::error("Field names can't be empty.")
                .at_path(root.key("fields").index(i)));
        }
        let appender = Appender::new(vec![NewField {
            field: Field::new(&config.target, config.algorithm.data_type(), true),
            at: root.key("target"),
        }]);
        Ok(Box::new(Runner { config, appender }))
    }
}

/// How one checksummed field is read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Read {
    /// Bytes as they are (binary fields).
    Bytes,
    /// Text as written elsewhere (every other type).
    Text,
}

/// Checksummed columns worked out for one set of incoming fields.
struct Plan {
    /// Incoming column index and how it is read, per checksummed field.
    columns: Vec<(usize, Read)>,
}

impl Plan {
    /// Finds the fields in `input` (all of them when none are configured).
    ///
    /// # Errors
    /// A missing field, or one that has no text form (lists, maps).
    fn new(c: &AddAChecksumConfig, input: &SchemaRef) -> Result<Self, Diagnostic> {
        let wanted: Vec<(usize, KeyPath)> = if c.fields.is_empty() {
            (0..input.fields().len())
                .map(|i| (i, KeyPath::root().key("fields")))
                .collect()
        } else {
            let mut found = Vec::with_capacity(c.fields.len());
            for (i, name) in c.fields.iter().enumerate() {
                let at = KeyPath::root().key("fields").index(i);
                found.push((find(input, name, at.clone())?, at));
            }
            found
        };
        let mut columns = Vec::with_capacity(wanted.len());
        for (index, at) in wanted {
            let field = input.field(index);
            let read = match types::value_type(field) {
                Some(ValueType::Binary) => Read::Bytes,
                Some(_) => Read::Text,
                None => {
                    return Err(Diagnostic::error(format!(
                        "\"{}\" has no text form, so it can't be checksummed.",
                        field.name()
                    ))
                    .with_detail(format!("its type is {}", field.data_type()))
                    .at_path(at));
                }
            };
            columns.push((index, read));
        }
        Ok(Self { columns })
    }

    /// The checksummed columns of `batch`, as plain text or binary arrays.
    ///
    /// # Errors
    /// Arrow failing to write a value as text (not expected once the types
    /// are checked).
    fn columns(&self, batch: &RecordBatch) -> Result<Vec<ArrayRef>, Diagnostic> {
        self.columns
            .iter()
            .map(|&(i, read)| {
                let column = batch.column(i);
                let to = match read {
                    Read::Bytes => DataType::Binary,
                    Read::Text => DataType::Utf8,
                };
                if column.data_type() == &to {
                    return Ok(Arc::clone(column));
                }
                cast(column, &to).map_err(|e| {
                    Diagnostic::error(format!(
                        "Field \"{}\" could not be read for the checksum.",
                        batch.schema_ref().field(i).name()
                    ))
                    .with_detail(e.to_string())
                })
            })
            .collect()
    }
}

/// Bytes of value `row` of `column` (a text or binary array from
/// [`Plan::columns`]); null is empty.
fn bytes(column: &dyn Array, row: usize) -> &[u8] {
    if column.is_null(row) {
        return &[];
    }
    match column.data_type() {
        DataType::Binary => column.as_binary::<i32>().value(row),
        _ => column.as_string::<i32>().value(row).as_bytes(),
    }
}

/// Runnable [`AddAChecksum`].
struct Runner {
    /// Checked config.
    config: AddAChecksumConfig,
    /// Appends the checksum field.
    appender: Appender,
}

impl Node for Runner {
    /// Checksums the fields of every record of each batch.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        let Runner {
            config,
            mut appender,
        } = *self;
        Box::pin(async move {
            let mut plan = PlanCache::default();
            while let Some(batch) = io.input.recv().await {
                let plan = plan.get(batch.schema_ref(), |s| Plan::new(&config, s))?;
                let columns = plan.columns(&batch)?;
                let sums = config.algorithm.column(&columns, batch.num_rows());
                if !io.output.send(appender.append(&batch, [sums])?).await {
                    break;
                }
            }
            Ok(())
        })
    }
}
