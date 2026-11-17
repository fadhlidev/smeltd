//! Field selection shared by the nodes that write records: which incoming
//! fields go out, in which order, under which name, and which get a text
//! format.

use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use smeltd_core::{Diagnostic, KeyPath, ValueType};
use smeltd_spec::suggest;

use crate::types::{BadValueOr, Converter, Format};

/// One field to write, as the node's config names it.
#[derive(Debug, Clone)]
pub(crate) struct Pick {
    /// Incoming field name.
    pub name: String,
    /// Name it is written under, when not `name`.
    pub key: Option<String>,
    /// How a number or date is written as text.
    pub format: Option<Format>,
}

impl Pick {
    /// Name the field is written under.
    pub(crate) fn key(&self) -> &str {
        self.key.as_deref().unwrap_or(&self.name)
    }
}

/// Checks `fields` before any record arrives: names set and unique, and
/// no two fields written under the same name.
///
/// # Errors
/// An empty or repeated name or key, pointed at it.
pub(crate) fn check(fields: &[Pick]) -> Result<(), Diagnostic> {
    for (i, f) in fields.iter().enumerate() {
        let at = KeyPath::root().key("fields").index(i);
        if f.name.trim().is_empty() {
            return Err(Diagnostic::error("Every field needs a \"name\".").at_path(at.key("name")));
        }
        if fields[..i].iter().any(|g| g.name == f.name) {
            return Err(Diagnostic::error(format!(
                "\"{}\" is written twice; name each field once.",
                f.name
            ))
            .at_path(at.key("name")));
        }
        if fields[..i].iter().any(|g| g.key() == f.key()) {
            let key = if f.key.is_some() { "key" } else { "name" };
            return Err(Diagnostic::error(format!(
                "Two fields are written as \"{}\"; give each its own key.",
                f.key()
            ))
            .at_path(at.key(key)));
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
pub(crate) struct Plan {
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
    pub(crate) fn new(fields: Option<&[Pick]>, input: &SchemaRef) -> Result<Self, Diagnostic> {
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
                Field::new(f.key(), DataType::Utf8, true)
            } else {
                field.as_ref().clone().with_name(f.key())
            });
            columns.push(Column { index, format });
        }
        Ok(Self {
            columns,
            schema: Arc::new(Schema::new(out)),
            whole: false,
        })
    }

    /// Fields of the written records.
    pub(crate) fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    /// The records of `batch` as they are written.
    ///
    /// # Errors
    /// A value its format can't write.
    pub(crate) fn apply(&self, batch: &RecordBatch) -> Result<RecordBatch, Diagnostic> {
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

#[cfg(test)]
mod tests {
    use super::*;

    /// Pick `name`, optionally renamed to `key`.
    fn pick(name: &str, key: Option<&str>) -> Pick {
        Pick {
            name: name.to_owned(),
            key: key.map(str::to_owned),
            format: None,
        }
    }

    /// Repeated keys point at the key when one is given, else the name.
    #[test]
    fn repeated_keys() {
        let d = check(&[pick("a", Some("x")), pick("b", Some("x"))]).expect_err("dup");
        assert!(d.summary.contains("\"x\""), "{}", d.summary);
        assert_eq!(
            d.location.path.as_ref().map(ToString::to_string).as_deref(),
            Some("fields[1].key")
        );
        let d = check(&[pick("a", Some("b")), pick("b", None)]).expect_err("dup");
        assert_eq!(
            d.location.path.as_ref().map(ToString::to_string).as_deref(),
            Some("fields[1].name")
        );
        check(&[pick("a", Some("b")), pick("b", Some("a"))]).expect("swapped names are fine");
    }

    /// A key renames the written field and keeps its type and metadata.
    #[test]
    fn renames() {
        let input = Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, true)]));
        let plan = Plan::new(Some(&[pick("a", Some("b"))]), &input).expect("plan");
        assert_eq!(plan.schema.field(0).name(), "b");
        assert_eq!(plan.schema.field(0).data_type(), &DataType::Int64);
        assert!(Arc::ptr_eq(plan.schema(), &plan.schema));
    }
}
