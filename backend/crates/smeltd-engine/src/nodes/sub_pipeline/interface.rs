//! The field interface of a sub-pipeline: fields the records crossing into
//! or out of it must have, optionally narrowed to just those fields.

use std::collections::HashSet;

use arrow_array::RecordBatch;
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath, ValueType};

use crate::types::{describe, value_type};

/// One field records must carry.
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct InterfaceField {
    /// Field name.
    #[schemars(extend("x-smeltd-widget" = "field"))]
    pub name: String,
    /// Type the field must have; any type when left out.
    #[serde(default, rename = "type")]
    pub ty: Option<ValueType>,
}

/// Config shared by `sub_pipeline_input` and `sub_pipeline_output`.
#[derive(Debug, Default, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct InterfaceConfig {
    /// Fields every record must have. Empty: records pass as they are.
    #[serde(default)]
    pub fields: Vec<InterfaceField>,
    /// Keep only the listed fields, in the listed order.
    #[serde(default)]
    pub only_listed: bool,
}

/// A checked [`InterfaceConfig`].
#[derive(Debug)]
pub struct Interface {
    /// Fields required, in order.
    fields: Vec<InterfaceField>,
    /// Whether batches are cut down to `fields`.
    only_listed: bool,
}

impl Interface {
    /// Checks names: none empty, none twice; `only_listed` needs fields.
    ///
    /// # Errors
    /// The first bad entry, at its key path.
    pub fn new(c: InterfaceConfig) -> Result<Self, Diagnostic> {
        let mut seen = HashSet::new();
        for (i, f) in c.fields.iter().enumerate() {
            let at = KeyPath::root().key("fields").index(i).key("name");
            if f.name.trim().is_empty() {
                return Err(Diagnostic::error("Give the field a name.").at_path(at));
            }
            if !seen.insert(f.name.as_str()) {
                return Err(
                    Diagnostic::error(format!("Field \"{}\" is listed twice.", f.name)).at_path(at),
                );
            }
        }
        if c.only_listed && c.fields.is_empty() {
            return Err(
                Diagnostic::error("List the fields to keep, or turn off \"only_listed\".")
                    .at_path(KeyPath::root().key("only_listed")),
            );
        }
        Ok(Self {
            fields: c.fields,
            only_listed: c.only_listed,
        })
    }

    /// `batch` checked against the interface, cut down to the listed fields
    /// with `only_listed`. Runs once per batch: a lookup per listed field.
    ///
    /// # Errors
    /// A listed field the batch lacks or that has another type. `side` names
    /// where the records cross ("given to" / "returned by"), for the message.
    pub fn apply(&self, batch: RecordBatch, side: &str) -> Result<RecordBatch, Diagnostic> {
        if self.fields.is_empty() {
            return Ok(batch);
        }
        let schema = batch.schema();
        let mut keep = Vec::with_capacity(self.fields.len());
        for f in &self.fields {
            let Ok(i) = schema.index_of(&f.name) else {
                return Err(Diagnostic::error(format!(
                    "Records {side} the sub-pipeline have no field \"{}\".",
                    f.name
                ))
                .with_detail(format!("fields present: {:?}", field_names(&batch))));
            };
            if let Some(want) = f.ty {
                let got = value_type(schema.field(i));
                if got != Some(want) {
                    let got = got.map_or("of an unsupported type", describe);
                    return Err(Diagnostic::error(format!(
                        "Field \"{}\" is {got}, but the sub-pipeline expects {}.",
                        f.name,
                        describe(want)
                    ))
                    .with_detail(format!("arrow type {}", schema.field(i).data_type())));
                }
            }
            keep.push(i);
        }
        if !self.only_listed {
            return Ok(batch);
        }
        batch.project(&keep).map_err(|e| {
            Diagnostic::error("The listed fields could not be kept.").with_detail(e.to_string())
        })
    }
}

/// Names of the fields of `batch`, for messages.
fn field_names(batch: &RecordBatch) -> Vec<String> {
    batch
        .schema()
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect()
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{ArrayRef, Int64Array, StringArray};
    use serde_json::json;

    use super::*;

    /// An interface from JSON config.
    fn interface(v: serde_json::Value) -> Result<Interface, Diagnostic> {
        Interface::new(serde_json::from_value(v).expect("config"))
    }

    /// One record with `id` (integer) and `name` (text).
    fn batch() -> RecordBatch {
        RecordBatch::try_from_iter([
            ("name", Arc::new(StringArray::from(vec!["é"])) as ArrayRef),
            ("id", Arc::new(Int64Array::from(vec![1])) as ArrayRef),
        ])
        .expect("batch")
    }

    /// No fields: batches pass untouched.
    #[test]
    fn empty_interface_passes() {
        let i = interface(json!({})).expect("ok");
        assert_eq!(i.apply(batch(), "given to").expect("pass"), batch());
    }

    /// Listed fields are checked; `only_listed` keeps them in listed order.
    #[test]
    fn checks_and_narrows() {
        let i = interface(
            json!({ "fields": [{ "name": "id", "type": "integer" }, { "name": "name" }] }),
        )
        .expect("ok");
        assert_eq!(i.apply(batch(), "given to").expect("pass"), batch());
        let i =
            interface(json!({ "fields": [{ "name": "id" }], "only_listed": true })).expect("ok");
        let out = i.apply(batch(), "given to").expect("narrow");
        assert_eq!(out.num_columns(), 1);
        assert_eq!(out.schema().field(0).name(), "id");
    }

    /// Missing fields and wrong types fail with plain words.
    #[test]
    fn mismatches_fail() {
        let i = interface(json!({ "fields": [{ "name": "nope" }] })).expect("ok");
        let e = i.apply(batch(), "given to").expect_err("missing");
        assert_eq!(
            e.summary,
            "Records given to the sub-pipeline have no field \"nope\"."
        );
        let i =
            interface(json!({ "fields": [{ "name": "name", "type": "integer" }] })).expect("ok");
        let e = i.apply(batch(), "returned by").expect_err("type");
        assert_eq!(
            e.summary,
            "Field \"name\" is text, but the sub-pipeline expects a whole number."
        );
    }

    /// Empty and repeated names, and `only_listed` without fields, are refused.
    #[test]
    fn config_errors() {
        let e = interface(json!({ "fields": [{ "name": " " }] })).expect_err("empty");
        assert_eq!(e.summary, "Give the field a name.");
        let e =
            interface(json!({ "fields": [{ "name": "a" }, { "name": "a" }] })).expect_err("twice");
        assert_eq!(e.location.path.expect("path").to_string(), "fields[1].name");
        let e = interface(json!({ "only_listed": true })).expect_err("nothing");
        assert!(e.summary.contains("only_listed"), "{e:?}");
    }
}
