//! `params:` of steps that run another definition: values handed to the
//! child's parameters, either fixed (after the parent's own `${...}` are
//! filled in) or taken from a field of the record the run is for.

use std::collections::BTreeMap;

use arrow_array::RecordBatch;
use schemars::JsonSchema;
use serde::Deserialize;
use serde_json::Value;
use smeltd_core::{Diagnostic, KeyPath};

/// One value handed to a child parameter.
#[derive(Debug, Clone, PartialEq, Deserialize, JsonSchema)]
#[serde(untagged)]
pub enum ParamValue {
    /// The value of a field of the record this run is for.
    Field {
        /// Incoming field holding the value.
        #[schemars(extend("x-smeltd-widget" = "field"))]
        field: String,
    },
    /// A fixed value: text, number, true/false or null.
    Fixed(Value),
}

/// Child parameter names and their values, as written.
pub type Params = BTreeMap<String, ParamValue>;

/// Checks `params`: plain names that a run may give; fields named.
///
/// # Errors
/// A name smeltd keeps for itself or that isn't a plain name, or an empty
/// field name, at `params.<name>`.
pub fn check(params: &Params) -> Result<(), Diagnostic> {
    let root = KeyPath::root().key("params");
    for (name, value) in params {
        let at = root.clone().key(name);
        crate::vars::check_settable(name).map_err(|d| d.at_path(at.clone()))?;
        if let ParamValue::Field { field } = value
            && field.trim().is_empty()
        {
            return Err(
                Diagnostic::error("Say which field holds the value.").at_path(at.key("field"))
            );
        }
    }
    Ok(())
}

/// The values for one child run: fixed values as they are, field values from
/// row `row` of `record`.
///
/// # Errors
/// A field value without a record to read it from (the step doesn't run
/// per record), or a field the record lacks.
pub fn resolve(
    params: &Params,
    record: Option<(&RecordBatch, usize)>,
) -> Result<BTreeMap<String, Value>, Diagnostic> {
    params
        .iter()
        .map(|(name, value)| {
            let v = match value {
                ParamValue::Fixed(v) => v.clone(),
                ParamValue::Field { field } => {
                    let at = KeyPath::root().key("params").key(name).key("field");
                    let Some((batch, row)) = record else {
                        return Err(Diagnostic::error(format!(
                            "Parameter \"{name}\" reads field \"{field}\", but there is no record. Run the step per record."
                        ))
                        .at_path(at));
                    };
                    let column = batch.column_by_name(field).ok_or_else(|| {
                        Diagnostic::error(format!("There is no field \"{field}\".")).at_path(at)
                    })?;
                    crate::types::json_value(column.as_ref(), row)?
                }
            };
            Ok((name.clone(), v))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{Int64Array, StringArray};
    use arrow_schema::{DataType, Field, Schema};
    use serde_json::json;

    use super::*;

    /// Params from YAML-ish JSON.
    fn params(v: Value) -> Params {
        serde_json::from_value(v).expect("params")
    }

    /// A two-row batch with fields `id` and `name`.
    fn batch() -> RecordBatch {
        let schema = Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("name", DataType::Utf8, true),
        ]);
        RecordBatch::try_new(
            Arc::new(schema),
            vec![
                Arc::new(Int64Array::from(vec![Some(1), None])),
                Arc::new(StringArray::from(vec!["a", "b"])),
            ],
        )
        .expect("batch")
    }

    /// Fixed values pass as written; field values come from the given row.
    #[test]
    fn resolves_fixed_and_field_values() {
        let p = params(
            json!({ "A": 1, "B": "x", "C": null, "ID": { "field": "id" }, "N": { "field": "name" } }),
        );
        check(&p).expect("valid");
        let b = batch();
        let got = resolve(&p, Some((&b, 1))).expect("resolve");
        assert_eq!(
            got,
            BTreeMap::from([
                ("A".to_owned(), json!(1)),
                ("B".to_owned(), json!("x")),
                ("C".to_owned(), Value::Null),
                ("ID".to_owned(), Value::Null),
                ("N".to_owned(), json!("b")),
            ])
        );
        assert!(resolve(&Params::new(), None).expect("empty").is_empty());
    }

    /// Field values need a record that has the field.
    #[test]
    fn field_values_need_a_record() {
        let p = params(json!({ "ID": { "field": "id" } }));
        let e = resolve(&p, None).expect_err("no record");
        assert!(e.summary.contains("Run the step per record"), "{e:?}");
        let p = params(json!({ "ID": { "field": "nope" } }));
        let b = batch();
        let e = resolve(&p, Some((&b, 0))).expect_err("no field");
        assert_eq!(e.summary, "There is no field \"nope\".");
        assert_eq!(
            e.location.path.expect("path").to_string(),
            "params.ID.field"
        );
    }

    /// Reserved, odd and empty names are refused where they are written.
    #[test]
    fn checks_names() {
        let e = check(&params(json!({ "run.id": 1 }))).expect_err("builtin");
        assert!(e.summary.contains("set by smeltd itself"), "{e:?}");
        let e = check(&params(json!({ "a b": 1 }))).expect_err("name");
        assert!(e.summary.contains("isn't a variable name"), "{e:?}");
        let e = check(&params(json!({ "SMELTD_X": 1 }))).expect_err("reserved");
        assert!(e.summary.contains("SMELTD_"), "{e:?}");
        let e = check(&params(json!({ "A": { "field": " " } }))).expect_err("empty");
        assert_eq!(e.summary, "Say which field holds the value.");
    }

    /// An object that isn't `{ field }` is a fixed JSON value.
    #[test]
    fn other_objects_are_fixed() {
        let p = params(json!({ "A": { "x": 1 } }));
        assert_eq!(p["A"], ParamValue::Fixed(json!({ "x": 1 })));
    }
}
