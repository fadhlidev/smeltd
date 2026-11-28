//! One Arrow value as JSON, for places that hand record values on as run
//! values: `set_variables` and the params of steps that run other files.

use arrow_array::Array;
use arrow_array::cast::AsArray;
use arrow_array::types::{Float64Type, Int64Type};
use arrow_cast::display::{ArrayFormatter, FormatOptions};
use arrow_schema::DataType;
use serde_json::Value;
use smeltd_core::Diagnostic;

/// The value at `row` of `column` as JSON: null stays null, whole numbers,
/// numbers and true/false keep their type, everything else is its text as
/// other nodes show it.
///
/// # Errors
/// Arrow failing to show the value (a bug).
pub fn json_value(column: &dyn Array, row: usize) -> Result<Value, Diagnostic> {
    if column.is_null(row) {
        return Ok(Value::Null);
    }
    Ok(match column.data_type() {
        DataType::Int64 => column.as_primitive::<Int64Type>().value(row).into(),
        DataType::Float64 => column.as_primitive::<Float64Type>().value(row).into(),
        DataType::Boolean => column.as_boolean().value(row).into(),
        _ => {
            let shown = ArrayFormatter::try_new(column, &FormatOptions::default())
                .map_err(|e| {
                    Diagnostic::error("The value could not be read.").with_detail(e.to_string())
                })?
                .value(row)
                .to_string();
            Value::String(shown)
        }
    })
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{BooleanArray, Date32Array, Float64Array, Int64Array, StringArray};
    use serde_json::json;

    use super::*;

    /// Numbers and booleans keep their type, nulls stay null, the rest is text.
    #[test]
    fn values_keep_their_kind() {
        let ints: Arc<dyn Array> = Arc::new(Int64Array::from(vec![Some(1), None]));
        assert_eq!(json_value(ints.as_ref(), 0).expect("int"), json!(1));
        assert_eq!(json_value(ints.as_ref(), 1).expect("null"), Value::Null);
        let f = Float64Array::from(vec![1.5]);
        assert_eq!(json_value(&f, 0).expect("float"), json!(1.5));
        let b = BooleanArray::from(vec![true]);
        assert_eq!(json_value(&b, 0).expect("bool"), json!(true));
        let s = StringArray::from(vec!["a", "é"]);
        assert_eq!(json_value(&s, 1).expect("text"), json!("é"));
        let d = Date32Array::from(vec![0]);
        assert_eq!(json_value(&d, 0).expect("date"), json!("1970-01-01"));
    }
}
