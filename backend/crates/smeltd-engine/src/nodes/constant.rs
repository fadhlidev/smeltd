//! Fields holding one value in every record, written in a node config
//! (`generate_records`, `add_constants`). Values are typed like everywhere
//! else: text goes through the same [`Converter`], so masks match.

use std::sync::Arc;

use arrow_array::{ArrayRef, BooleanArray, Float64Array, Int64Array, StringArray};
use arrow_schema::{DataType, Field};
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath, ValueType};

use crate::types::{self, BadValueOr, Converter, Format};

/// A field with the same value in every record.
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ConstantField {
    /// Field name.
    pub name: String,
    /// Field type.
    #[serde(rename = "type", default = "string_type")]
    pub ty: ValueType,
    /// Value in every record. Leave out for null.
    #[serde(default)]
    pub value: serde_json::Value,
    /// How a text `value` is read, e.g. `mask: "%d/%m/%Y"` for dates.
    #[serde(default)]
    pub format: Format,
}

/// Default field type.
fn string_type() -> ValueType {
    ValueType::String
}

impl ConstantField {
    /// Output field plus `rows` copies of the value as an Arrow column, or
    /// why that's impossible (paths relative to this field).
    pub fn column(&self, rows: usize) -> Result<(Field, ArrayRef), Diagnostic> {
        let column = column(self, rows)?;
        let meta = types::field(&self.name, self.ty, None);
        let field = Field::new(&self.name, column.data_type().clone(), true)
            .with_metadata(meta.metadata().clone());
        Ok((field, column))
    }
}

/// `rows` copies of the field's value as an Arrow column, or why that's impossible.
fn column(f: &ConstantField, rows: usize) -> Result<ArrayRef, Diagnostic> {
    use serde_json::Value as J;
    let at = || KeyPath::root().key("value");
    let mismatch = |want: &str| {
        Diagnostic::error(format!(
            "The value of \"{}\" must be {want}, but it is {}.",
            f.name,
            describe(&f.value)
        ))
        .with_detail(format!(
            "field `{}`: expected {:?}, got {}",
            f.name, f.ty, f.value
        ))
        .at_path(at())
    };
    let column: ArrayRef = match (f.ty, &f.value) {
        (ValueType::String, J::Null) => Arc::new(StringArray::new_null(rows)),
        (ValueType::String, J::String(s)) => Arc::new(StringArray::new_repeated(s, rows)),
        (ValueType::String, J::Number(_) | J::Bool(_)) => {
            Arc::new(StringArray::new_repeated(f.value.to_string(), rows))
        }
        (ValueType::String, _) => return Err(mismatch("text")),
        (ValueType::Integer, J::Null) => Arc::new(Int64Array::new_null(rows)),
        (ValueType::Integer, J::Number(n)) => {
            let n = n.as_i64().ok_or_else(|| mismatch("a whole number"))?;
            Arc::new(Int64Array::from_value(n, rows))
        }
        (ValueType::Integer, _) => return Err(mismatch("a whole number")),
        (ValueType::Number, J::Null) => Arc::new(Float64Array::new_null(rows)),
        (ValueType::Number, J::Number(n)) => {
            let n = n.as_f64().ok_or_else(|| mismatch("a number"))?;
            Arc::new(Float64Array::from_value(n, rows))
        }
        (ValueType::Number, _) => return Err(mismatch("a number")),
        (ValueType::Boolean, J::Null) => Arc::new(BooleanArray::new_null(rows)),
        (ValueType::Boolean, J::Bool(b)) => Arc::new(BooleanArray::from(vec![*b; rows])),
        (ValueType::Boolean, _) => return Err(mismatch("true or false")),
        (other, J::Null) => arrow_array::new_null_array(&types::data_type(other, None), rows),
        (other, value) => {
            // Everything else is written as text (JSON as its own text) and
            // converted, so masks and parsing match every other node.
            let text = match value {
                J::String(s) => s.clone(),
                v if other == ValueType::Json || matches!(v, J::Number(_)) => v.to_string(),
                _ => return Err(mismatch(types::describe(other))),
            };
            let source: ArrayRef = Arc::new(StringArray::new_repeated(&text, rows));
            let converter = Converter::new(&DataType::Utf8, other, None, &f.format)?;
            match converter.convert(&source) {
                Ok(column) => column,
                Err(BadValueOr::Bad(bad)) => {
                    return Err(bad
                        .to_diagnostic(f.format.mask.as_deref())
                        .with_detail(format!("field `{}`", f.name))
                        .at_path(at()));
                }
                Err(BadValueOr::Other(d)) => return Err(d),
            }
        }
    };
    Ok(column)
}

/// Plain-words description of a JSON value, for messages.
fn describe(v: &serde_json::Value) -> String {
    use serde_json::Value as J;
    match v {
        J::Null => "empty".into(),
        J::Bool(b) => format!("{b}"),
        J::Number(n) => format!("the number {n}"),
        J::String(s) => format!("the text \"{s}\""),
        J::Array(_) => "a list".into(),
        J::Object(_) => "a mapping".into(),
    }
}
