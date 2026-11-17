//! Per-field constants typed like the field they go into, for nodes that
//! compare or fill field values (`if_null`, `null_if`). The value is written
//! as text in the config and converted with the same [`Converter`] as
//! everywhere else, so masks and parsing match.

use std::collections::HashSet;
use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch, RecordBatchOptions, Scalar, StringArray};
use arrow_cast::{CastOptions, cast_with_options};
use arrow_schema::{ArrowError, DataType, Field, Schema, SchemaRef};
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};
use smeltd_spec::suggest::hint;

use crate::types::{self, BadValueOr, Converter, Format};

/// One field and its constant.
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct FieldValue {
    /// Incoming field.
    pub field: String,
    /// The constant, written as text (numbers and `true`/`false` also work).
    /// It is read as the field's type.
    pub value: serde_json::Value,
    /// How a text `value` is read, e.g. `mask: "%d/%m/%Y"` for dates.
    #[serde(default)]
    pub format: Format,
}

/// Checks a list of entries before any data is seen: not empty, names set,
/// each field once, and `value` not null.
///
/// # Errors
/// The first mistake, under `fields`.
pub(crate) fn check(fields: &[FieldValue]) -> Result<(), Diagnostic> {
    let root = KeyPath::root().key("fields");
    if fields.is_empty() {
        return Err(Diagnostic::error("Add at least one field.").at_path(root));
    }
    let mut seen = HashSet::new();
    for (i, f) in fields.iter().enumerate() {
        let at = root.clone().index(i);
        if f.field.trim().is_empty() {
            return Err(Diagnostic::error("\"field\" can't be empty.").at_path(at.key("field")));
        }
        if !seen.insert(f.field.as_str()) {
            return Err(Diagnostic::error(format!(
                "\"{}\" is listed twice; keep one entry for it.",
                f.field
            ))
            .at_path(at.key("field")));
        }
        if text(&f.value).is_none() {
            return Err(
                Diagnostic::error("\"value\" must be text, a number, true or false.")
                    .at_path(at.key("value")),
            );
        }
    }
    Ok(())
}

/// A JSON scalar as the text it stands for; `None` for null, lists and maps.
fn text(v: &serde_json::Value) -> Option<String> {
    use serde_json::Value as J;
    match v {
        J::String(s) => Some(s.clone()),
        J::Number(_) | J::Bool(_) => Some(v.to_string()),
        J::Null | J::Array(_) | J::Object(_) => None,
    }
}

/// A column operation taking the column and the field's constant.
pub(crate) type Kernel = fn(&ArrayRef, &Scalar<ArrayRef>) -> Result<ArrayRef, ArrowError>;

/// Entries bound to one set of incoming fields.
pub(crate) struct Plan {
    /// Incoming fields this plan was built for.
    input: SchemaRef,
    /// Outgoing fields: the incoming ones, listed fields marked nullable
    /// (a node may write nulls into a field declared without them).
    output: SchemaRef,
    /// Column index and its constant, per entry.
    targets: Vec<(usize, Scalar<ArrayRef>)>,
}

impl Plan {
    /// Finds each field in `input` and converts its constant to its type.
    ///
    /// # Errors
    /// A missing field (at `field`), or a value or format that doesn't fit
    /// the field's type (at `value` / `format`).
    pub fn new(fields: &[FieldValue], input: &SchemaRef) -> Result<Self, Diagnostic> {
        let root = KeyPath::root().key("fields");
        let targets = fields
            .iter()
            .enumerate()
            .map(|(i, f)| {
                let at = root.clone().index(i);
                let index = find(input, &f.field, &at)?;
                let value = constant(input.field(index).data_type(), f, &at)?;
                Ok((index, Scalar::new(value)))
            })
            .collect::<Result<Vec<_>, Diagnostic>>()?;
        let mut fields: Vec<Field> = input.fields().iter().map(|f| f.as_ref().clone()).collect();
        for (index, _) in &targets {
            fields[*index].set_nullable(true);
        }
        Ok(Self {
            input: input.clone(),
            output: Arc::new(Schema::new_with_metadata(fields, input.metadata().clone())),
            targets,
        })
    }

    /// True when this plan was built for these incoming fields.
    pub fn fits(&self, input: &SchemaRef) -> bool {
        Arc::ptr_eq(&self.input, input) || *self.input == **input
    }

    /// `batch` with `kernel` applied to each listed column; others shared.
    ///
    /// # Errors
    /// Arrow refusing the operation (not expected: types match by construction).
    pub fn apply(&self, batch: &RecordBatch, kernel: Kernel) -> Result<RecordBatch, Diagnostic> {
        let mut columns = batch.columns().to_vec();
        for (index, value) in &self.targets {
            columns[*index] = kernel(&columns[*index], value).map_err(failed)?;
        }
        let options = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
        RecordBatch::try_new_with_options(self.output.clone(), columns, &options).map_err(failed)
    }
}

/// Index of `name` in `input`, or an error at `at.field`.
fn find(input: &SchemaRef, name: &str, at: &KeyPath) -> Result<usize, Diagnostic> {
    input.index_of(name).map_err(|_| {
        let names = input.fields().iter().map(|f| f.name().as_str());
        Diagnostic::error(format!(
            "There is no field \"{name}\" here.{}",
            hint(name, names)
        ))
        .at_path(at.clone().key("field"))
    })
}

/// `f.value` as a one-row column of type `ty`.
fn constant(ty: &DataType, f: &FieldValue, at: &KeyPath) -> Result<ArrayRef, Diagnostic> {
    let field = Field::new(&f.field, ty.clone(), true);
    let Some(logical) = types::value_type(&field) else {
        return Err(Diagnostic::error(format!(
            "\"{}\" has a type this node can't work with.",
            f.field
        ))
        .with_detail(format!("its type is {ty}"))
        .at_path(at.clone().key("field")));
    };
    let scale = match ty {
        DataType::Decimal32(_, s)
        | DataType::Decimal64(_, s)
        | DataType::Decimal128(_, s)
        | DataType::Decimal256(_, s) => Some(*s),
        _ => None,
    };
    let source: ArrayRef = Arc::new(StringArray::from(vec![text(&f.value)]));
    let converter =
        Converter::new(&DataType::Utf8, logical, scale, &f.format).map_err(|d| d.under(at))?;
    let value = match converter.convert(&source) {
        Ok(v) => v,
        Err(BadValueOr::Bad(bad)) => {
            return Err(bad
                .to_diagnostic(f.format.mask.as_deref())
                .with_detail(format!(
                    "field `{}` holds {}",
                    f.field,
                    types::describe(logical)
                ))
                .at_path(at.clone().key("value")));
        }
        Err(BadValueOr::Other(d)) => return Err(d.under(at)),
    };
    // Same logical type, maybe another width (Int32, Utf8View, ...).
    let options = CastOptions {
        safe: false,
        ..CastOptions::default()
    };
    cast_with_options(&value, ty, &options).map_err(|e| {
        Diagnostic::error(format!("\"value\" doesn't fit \"{}\".", f.field))
            .with_detail(e.to_string())
            .at_path(at.clone().key("value"))
    })
}

/// Arrow errors while applying.
fn failed(e: impl std::fmt::Display) -> Diagnostic {
    Diagnostic::error("The field values could not be changed.").with_detail(e.to_string())
}
