//! Binds `fields` of `text_file_output` to the incoming records: which
//! columns go out, in which order, and which get a text format.

use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use smeltd_core::{Diagnostic, KeyPath, ValueType};
use smeltd_spec::suggest;

use super::OutField;
use crate::types::{BadValueOr, Converter};

/// Checks `fields` before any record arrives: names set and unique.
///
/// # Errors
/// An empty or repeated name, pointed at it.
pub(super) fn check_fields(fields: &[OutField]) -> Result<(), Diagnostic> {
    for (i, f) in fields.iter().enumerate() {
        let at = KeyPath::root().key("fields").index(i).key("name");
        if f.name.trim().is_empty() {
            return Err(Diagnostic::error("Every field needs a \"name\".").at_path(at));
        }
        if fields[..i].iter().any(|g| g.name == f.name) {
            return Err(Diagnostic::error(format!(
                "\"{}\" is written twice; name each field once.",
                f.name
            ))
            .at_path(at));
        }
    }
    Ok(())
}

/// One written column.
struct Column {
    /// Index in the incoming records.
    index: usize,
    /// Conversion to text when the field has a `format`.
    format: Option<(Converter, Option<String>)>,
}

/// What goes out for one set of incoming fields.
pub(super) struct Plan {
    /// Written columns, in order. Empty with `whole` set.
    columns: Vec<Column>,
    /// Fields of the written records.
    schema: SchemaRef,
    /// True when every incoming column goes out as is.
    whole: bool,
}

impl Plan {
    /// Binds `fields` (or all, when `None`) to `input`.
    ///
    /// # Errors
    /// A field the records lack, or a format that doesn't fit its type.
    pub(super) fn new(fields: Option<&[OutField]>, input: &SchemaRef) -> Result<Self, Diagnostic> {
        let Some(fields) = fields else {
            return Ok(Self {
                columns: Vec::new(),
                schema: input.clone(),
                whole: true,
            });
        };
        let mut columns = Vec::with_capacity(fields.len());
        let mut out = Vec::with_capacity(fields.len());
        for (i, f) in fields.iter().enumerate() {
            let at = KeyPath::root().key("fields").index(i);
            let index = input
                .index_of(&f.name)
                .map_err(|_| missing(&f.name, input, &at))?;
            let field = input.field(index);
            let format = match &f.format {
                None => None,
                Some(fmt) => {
                    let conv = Converter::new(field.data_type(), ValueType::String, None, fmt)
                        .map_err(|d| d.at_path(at.key("format")))?;
                    Some((conv, fmt.mask.clone()))
                }
            };
            out.push(if format.is_some() {
                Field::new(&f.name, DataType::Utf8, true)
            } else {
                field.as_ref().clone()
            });
            columns.push(Column { index, format });
        }
        Ok(Self {
            columns,
            schema: Arc::new(Schema::new(out)),
            whole: false,
        })
    }

    /// The records of `batch` as they are written.
    ///
    /// # Errors
    /// A value its format can't write.
    pub(super) fn apply(&self, batch: &RecordBatch) -> Result<RecordBatch, Diagnostic> {
        if self.whole {
            return Ok(batch.clone());
        }
        let mut arrays: Vec<ArrayRef> = Vec::with_capacity(self.columns.len());
        for c in &self.columns {
            let col = batch.column(c.index);
            arrays.push(match &c.format {
                None => col.clone(),
                Some((conv, mask)) => conv.convert(col).map_err(|e| match e {
                    BadValueOr::Bad(b) => b.to_diagnostic(mask.as_deref()),
                    BadValueOr::Other(d) => d,
                })?,
            });
        }
        RecordBatch::try_new(self.schema.clone(), arrays).map_err(|e| {
            Diagnostic::error("Can't arrange the fields to write.").with_detail(e.to_string())
        })
    }
}

/// The records lack `name`.
fn missing(name: &str, input: &SchemaRef, at: &KeyPath) -> Diagnostic {
    let names = input.fields().iter().map(|f| f.name().as_str());
    Diagnostic::error(format!(
        "The records have no field \"{name}\".{}",
        suggest::hint(name, names)
    ))
    .with_detail(format!(
        "incoming fields: {}",
        input
            .fields()
            .iter()
            .map(|f| f.name().as_str())
            .collect::<Vec<_>>()
            .join(", ")
    ))
    .at_path(at.clone().key("name"))
}
