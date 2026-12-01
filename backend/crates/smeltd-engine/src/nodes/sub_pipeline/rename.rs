//! Renaming fields on the way into or out of a sub-pipeline, for
//! `sub_pipeline_simple`. A rename puts new names over the same columns: no
//! value is copied, and the new layout is worked out once per set of
//! incoming fields.

use std::collections::HashSet;
use std::sync::Arc;

use arrow_array::{RecordBatch, RecordBatchOptions};
use arrow_schema::{Field, Schema, SchemaRef};
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

/// One field renamed as it crosses into or out of the sub-pipeline.
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Rename {
    /// Name the field has before crossing.
    #[schemars(extend("x-smeltd-widget" = "field"))]
    pub field: String,
    /// Name it has after crossing.
    #[serde(rename = "as")]
    pub to: String,
}

/// Renames fields of batches as listed under one config key.
#[derive(Debug)]
pub(crate) struct Renamer {
    /// Config key of the list (`inputs`, `outputs`), for key paths.
    list: &'static str,
    /// Renames, in listed order.
    renames: Vec<Rename>,
    /// Incoming and output fields of the last layout.
    layout: Option<(SchemaRef, SchemaRef)>,
}

impl Renamer {
    /// Checks the list under `list`: no blank name, no field listed twice,
    /// no new name given twice. `None` when the list is empty, so batches
    /// then pass untouched.
    ///
    /// # Errors
    /// The first bad entry, at its key path.
    pub fn new(list: &'static str, renames: Vec<Rename>) -> Result<Option<Self>, Diagnostic> {
        let (mut from, mut to) = (HashSet::new(), HashSet::new());
        for (i, r) in renames.iter().enumerate() {
            let at = KeyPath::root().key(list).index(i);
            if r.field.trim().is_empty() {
                return Err(
                    Diagnostic::error("Say which field to rename.").at_path(at.key("field"))
                );
            }
            if r.to.trim().is_empty() {
                return Err(
                    Diagnostic::error(format!("Give field \"{}\" its new name.", r.field))
                        .at_path(at.key("as")),
                );
            }
            if !from.insert(r.field.as_str()) {
                return Err(
                    Diagnostic::error(format!("Field \"{}\" is listed twice.", r.field))
                        .at_path(at.key("field")),
                );
            }
            if !to.insert(r.to.as_str()) {
                return Err(
                    Diagnostic::error(format!("Two fields are renamed to \"{}\".", r.to))
                        .at_path(at.key("as")),
                );
            }
        }
        Ok((!renames.is_empty()).then_some(Self {
            list,
            renames,
            layout: None,
        }))
    }

    /// `batch` with the listed fields renamed; the columns are shared.
    ///
    /// # Errors
    /// A listed field the batch lacks, or a new name another field of the
    /// batch already has, at the entry's key path.
    pub fn apply(&mut self, batch: &RecordBatch) -> Result<RecordBatch, Diagnostic> {
        let schema = self.output(batch.schema_ref())?;
        let options = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
        RecordBatch::try_new_with_options(schema, batch.columns().to_vec(), &options).map_err(|e| {
            Diagnostic::error("The fields could not be renamed.").with_detail(e.to_string())
        })
    }

    /// Output fields for `input`, reusing the last layout when it fits.
    fn output(&mut self, input: &SchemaRef) -> Result<SchemaRef, Diagnostic> {
        if let Some((i, o)) = &self.layout
            && (Arc::ptr_eq(i, input) || **i == **input)
        {
            return Ok(o.clone());
        }
        let mut fields: Vec<Field> = input.fields().iter().map(|f| f.as_ref().clone()).collect();
        for (i, r) in self.renames.iter().enumerate() {
            let at = KeyPath::root().key(self.list).index(i);
            let Some(n) = input.index_of(&r.field).ok() else {
                return Err(Diagnostic::error(format!(
                    "The records have no field \"{}\".",
                    r.field
                ))
                .at_path(at.key("field")));
            };
            fields[n] = fields[n].clone().with_name(r.to.clone());
        }
        let mut seen = HashSet::new();
        for f in &fields {
            if !seen.insert(f.name().as_str()) {
                let i = self
                    .renames
                    .iter()
                    .position(|r| &r.to == f.name())
                    .unwrap_or_default();
                return Err(Diagnostic::error(format!(
                    "The records already have a field \"{}\".",
                    f.name()
                ))
                .with_detail("pick another name, or rename that field too")
                .at_path(KeyPath::root().key(self.list).index(i).key("as")));
            }
        }
        let output = Arc::new(Schema::new_with_metadata(fields, input.metadata().clone()));
        self.layout = Some((input.clone(), output.clone()));
        Ok(output)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{ArrayRef, Int64Array, StringArray};

    use super::*;

    /// A rename of `field` to `to`.
    fn r(field: &str, to: &str) -> Rename {
        Rename {
            field: field.into(),
            to: to.into(),
        }
    }

    /// Two records of `a` (integer) and `b` (string).
    fn batch() -> RecordBatch {
        let a: ArrayRef = Arc::new(Int64Array::from(vec![1, 2]));
        let b: ArrayRef = Arc::new(StringArray::from(vec!["x", "y"]));
        RecordBatch::try_from_iter([("a", a), ("b", b)]).expect("batch")
    }

    /// Names of the fields of `b`, in order.
    fn names(b: &RecordBatch) -> Vec<String> {
        b.schema()
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect()
    }

    /// The key path a diagnostic points at, as text.
    fn at(d: &Diagnostic) -> String {
        d.location
            .path
            .as_ref()
            .map(ToString::to_string)
            .unwrap_or_default()
    }

    /// An empty list gives no renamer, so batches pass untouched.
    #[test]
    fn empty_list_renames_nothing() {
        assert!(Renamer::new("inputs", vec![]).expect("ok").is_none());
    }

    /// Blank names, a field listed twice and a new name given twice are
    /// refused at their entry.
    #[test]
    fn refuses_bad_entries() {
        let cases = [
            (vec![r(" ", "x")], "inputs[0].field", "Say which"),
            (vec![r("a", "")], "inputs[0].as", "new name"),
            (vec![r("a", "x"), r("a", "y")], "inputs[1].field", "twice"),
            (vec![r("a", "x"), r("b", "x")], "inputs[1].as", "Two fields"),
        ];
        for (list, path, text) in cases {
            let e = Renamer::new("inputs", list).expect_err("refused");
            assert_eq!(at(&e), path);
            assert!(e.summary.contains(text), "{}", e.summary);
        }
    }

    /// A renamed field keeps its place, type and column.
    #[test]
    fn renames_in_place_and_shares_columns() {
        let mut m = Renamer::new("inputs", vec![r("a", "id")])
            .expect("ok")
            .expect("some");
        let input = batch();
        let out = m.apply(&input).expect("renamed");
        assert_eq!(names(&out), ["id", "b"]);
        assert_eq!(out.num_rows(), 2);
        assert!(Arc::ptr_eq(out.column(0), input.column(0)));
        assert_eq!(
            out.schema().field(0).data_type(),
            input.schema().field(0).data_type()
        );
    }

    /// Two fields can swap names.
    #[test]
    fn swaps_two_names() {
        let mut m = Renamer::new("outputs", vec![r("a", "b"), r("b", "a")])
            .expect("ok")
            .expect("some");
        assert_eq!(names(&m.apply(&batch()).expect("renamed")), ["b", "a"]);
    }

    /// The same incoming fields reuse the worked-out layout.
    #[test]
    fn reuses_the_layout_for_the_same_fields() {
        let mut m = Renamer::new("inputs", vec![r("b", "s")])
            .expect("ok")
            .expect("some");
        let one = m.apply(&batch()).expect("one");
        let two = m.apply(&batch()).expect("two");
        assert!(Arc::ptr_eq(&one.schema(), &two.schema()));
    }

    /// An empty batch is renamed too and stays empty.
    #[test]
    fn keeps_empty_batches() {
        let mut m = Renamer::new("inputs", vec![r("a", "z")])
            .expect("ok")
            .expect("some");
        let out = m.apply(&batch().slice(0, 0)).expect("renamed");
        assert_eq!(
            (out.num_rows(), names(&out)),
            (0, vec!["z".into(), "b".into()])
        );
    }

    /// A listed field the records lack fails at that entry.
    #[test]
    fn missing_field_fails_at_its_entry() {
        let mut m = Renamer::new("outputs", vec![r("a", "x"), r("nope", "y")])
            .expect("ok")
            .expect("some");
        let e = m.apply(&batch()).expect_err("missing");
        assert_eq!(at(&e), "outputs[1].field");
        assert!(e.summary.contains("no field \"nope\""), "{}", e.summary);
    }

    /// A new name another field already has fails at that entry.
    #[test]
    fn clash_with_another_field_fails_at_its_entry() {
        let mut m = Renamer::new("inputs", vec![r("a", "b")])
            .expect("ok")
            .expect("some");
        let e = m.apply(&batch()).expect_err("clash");
        assert_eq!(at(&e), "inputs[0].as");
        assert!(
            e.summary.contains("already have a field \"b\""),
            "{}",
            e.summary
        );
    }
}
