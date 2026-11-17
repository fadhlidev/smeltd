//! `add_constants`: appends fields holding the same value in every record.
//!
//! ```yaml
//! - id: tag
//!   type: add_constants
//!   fields:
//!     - { name: source, value: crm }
//!     - { name: loaded_on, type: date, value: "01/02/2024", format: { mask: "%d/%m/%Y" } }
//! ```
//!
//! Values are checked and typed while validating. Running only slices a
//! prepared column per batch, so nothing is allocated per record.

use std::collections::HashSet;
use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch, RecordBatchOptions};
use arrow_schema::{Field, Schema, SchemaRef};
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use super::constant::ConstantField;
use crate::pipeline::{BATCH_ROWS, Node, NodeFuture, NodeIo};
use crate::registry::NodeSpec;

/// Node type marker.
pub struct AddConstants;

/// Config of [`AddConstants`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct AddConstantsConfig {
    /// Fields to append, in order, after the incoming fields.
    pub fields: Vec<ConstantField>,
}

impl NodeSpec for AddConstants {
    const TYPE: &'static str = "add_constants";
    type Config = AddConstantsConfig;

    /// Checks names and types every value into a [`BATCH_ROWS`]-long column.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        let root = KeyPath::root().key("fields");
        if config.fields.is_empty() {
            return Err(Diagnostic::error("Add at least one field.").at_path(root));
        }
        let mut seen = HashSet::new();
        let mut constants = Vec::with_capacity(config.fields.len());
        for (i, f) in config.fields.into_iter().enumerate() {
            let at = root.clone().index(i);
            if f.name.trim().is_empty() {
                return Err(Diagnostic::error("A field needs a name.").at_path(at.key("name")));
            }
            if !seen.insert(f.name.clone()) {
                return Err(Diagnostic::error(format!(
                    "\"{}\" is added twice. Each field needs its own name.",
                    f.name
                ))
                .at_path(at.key("name")));
            }
            let (field, column) = f.column(BATCH_ROWS).map_err(|d| d.under(&at))?;
            constants.push(Constant {
                def: f,
                field,
                column,
            });
        }
        Ok(Box::new(Adder {
            constants,
            layout: None,
        }))
    }
}

/// One prepared constant.
struct Constant {
    /// Its config, to grow the column for oversized batches.
    def: ConstantField,
    /// Output field.
    field: Field,
    /// The value repeated at least as many times as the largest batch seen.
    column: ArrayRef,
}

/// Output fields for one set of incoming fields.
struct Layout {
    /// Incoming fields.
    input: SchemaRef,
    /// Incoming plus constant fields.
    output: SchemaRef,
}

/// Runnable [`AddConstants`].
struct Adder {
    /// Prepared constants, in output order.
    constants: Vec<Constant>,
    /// Layout for the last incoming fields. Rebuilt only when they change.
    layout: Option<Layout>,
}

impl Adder {
    /// Output fields for `input`.
    ///
    /// # Errors
    /// A constant named like an incoming field (path at its `name`).
    fn layout(&self, input: &SchemaRef) -> Result<Layout, Diagnostic> {
        let mut fields: Vec<Field> = input.fields().iter().map(|f| f.as_ref().clone()).collect();
        for (i, c) in self.constants.iter().enumerate() {
            if input.field_with_name(c.field.name()).is_ok() {
                return Err(Diagnostic::error(format!(
                    "The records already have a field \"{}\".",
                    c.field.name()
                ))
                .with_detail("rename the constant, or drop the field first with select_values")
                .at_path(KeyPath::root().key("fields").index(i).key("name")));
            }
            fields.push(c.field.clone());
        }
        Ok(Layout {
            input: input.clone(),
            output: Arc::new(Schema::new_with_metadata(fields, input.metadata().clone())),
        })
    }

    /// `batch` with the constants appended, sharing its columns.
    ///
    /// # Errors
    /// Arrow refusing the batch (a bug: the layout is built to match).
    fn add(&mut self, batch: &RecordBatch) -> Result<RecordBatch, Diagnostic> {
        let fits = |l: &Layout| {
            Arc::ptr_eq(&l.input, batch.schema_ref()) || *l.input == **batch.schema_ref()
        };
        if !self.layout.as_ref().is_some_and(fits) {
            self.layout = Some(self.layout(batch.schema_ref())?);
        }
        let rows = batch.num_rows();
        let mut columns = batch.columns().to_vec();
        for c in &mut self.constants {
            if c.column.len() < rows {
                // Only for batches larger than usual; kept for the next ones.
                c.column = c.def.column(rows)?.1;
            }
            columns.push(c.column.slice(0, rows));
        }
        let output = self
            .layout
            .as_ref()
            .expect("laid out just above")
            .output
            .clone();
        let options = RecordBatchOptions::new().with_row_count(Some(rows));
        RecordBatch::try_new_with_options(output, columns, &options).map_err(|e| {
            Diagnostic::error("The constants could not be added.").with_detail(e.to_string())
        })
    }
}

impl Node for Adder {
    /// Appends the constants to every batch.
    fn run(mut self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            while let Some(batch) = io.input.recv().await {
                let out = self.add(&batch)?;
                if !io.output.send(out).await {
                    break;
                }
            }
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use arrow_array::{Array, Int64Array, StringArray};
    use arrow_cast::display::{ArrayFormatter, FormatOptions};
    use arrow_schema::DataType;
    use serde_json::json;

    use super::*;
    use crate::nodes::testing::{collect, config};

    /// Builds from JSON.
    fn build(v: serde_json::Value) -> Result<Box<dyn Node>, Diagnostic> {
        AddConstants::build(config(v))
    }

    /// Batch with one integer field `n` of `rows` records.
    fn batch(rows: usize) -> RecordBatch {
        let n: ArrayRef = Arc::new(Int64Array::from_iter_values(0..rows as i64));
        RecordBatch::try_from_iter([("n", n)]).expect("batch")
    }

    /// Column `c` as text.
    fn col(b: &RecordBatch, c: usize) -> Vec<String> {
        let opts = FormatOptions::default().with_null("null");
        let f = ArrayFormatter::try_new(b.column(c).as_ref(), &opts).expect("formatter");
        (0..b.num_rows()).map(|r| f.value(r).to_string()).collect()
    }

    /// Constants are appended after the incoming fields, typed, in order.
    #[tokio::test]
    async fn appends_typed_constants() {
        let node = build(json!({ "fields": [
            { "name": "src", "value": "crm" },
            { "name": "on", "type": "date", "value": "01/02/2024", "format": { "mask": "%d/%m/%Y" } },
            { "name": "gone" }
        ] }))
        .expect("build");
        let input = batch(3);
        let out = collect(node, vec![input.clone(), batch(0)])
            .await
            .expect("runs");
        let b = &out[0];
        let names: Vec<_> = b
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect();
        assert_eq!(names, ["n", "src", "on", "gone"]);
        assert!(
            Arc::ptr_eq(b.column(0), input.column(0)),
            "incoming not copied"
        );
        assert_eq!(col(b, 1), ["crm"; 3]);
        assert_eq!(b.schema().field(2).data_type(), &DataType::Date32);
        assert_eq!(col(b, 2), ["2024-02-01"; 3]);
        assert_eq!(b.column(3).null_count(), 3);
        assert_eq!(out[1].num_rows(), 0);
        assert_eq!(out[1].num_columns(), 4);
    }

    /// A batch larger than the prepared column still gets every value.
    #[tokio::test]
    async fn grows_for_large_batches() {
        let node = build(json!({ "fields": [{ "name": "k", "type": "integer", "value": 7 }] }))
            .expect("build");
        let rows = BATCH_ROWS + 5;
        let out = collect(node, vec![batch(rows), batch(2)])
            .await
            .expect("runs");
        let k = out[0]
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("ints");
        assert_eq!(k.len(), rows);
        assert!(k.values().iter().all(|v| *v == 7));
        assert_eq!(col(&out[1], 1), ["7", "7"]);
    }

    /// New incoming fields get a new layout.
    #[tokio::test]
    async fn relayouts_on_new_fields() {
        let node = build(json!({ "fields": [{ "name": "k", "value": "x" }] })).expect("build");
        let s: ArrayRef = Arc::new(StringArray::from(vec!["a"]));
        let other = RecordBatch::try_from_iter([("s", s)]).expect("batch");
        let out = collect(node, vec![batch(1), other]).await.expect("runs");
        assert_eq!(out[0].schema().field(0).name(), "n");
        assert_eq!(out[1].schema().field(0).name(), "s");
        assert_eq!(out[1].schema().field(1).name(), "k");
    }

    /// A constant named like an incoming field fails at its name.
    #[tokio::test]
    async fn clash_with_incoming_fails() {
        let node = build(json!({ "fields": [{ "name": "a" }, { "name": "n" }] })).expect("build");
        let d = collect(node, vec![batch(1)]).await.expect_err("clash");
        assert_eq!(d.summary, "The records already have a field \"n\".");
        assert_eq!(
            d.location.path.map(|p| p.to_string()).as_deref(),
            Some("fields[1].name")
        );
    }

    /// Config problems found while validating, with their paths.
    #[test]
    fn config_errors() {
        let cases = [
            (json!({ "fields": [] }), "fields"),
            (json!({ "fields": [{ "name": "" }] }), "fields[0].name"),
            (
                json!({ "fields": [{ "name": "a" }, { "name": "a" }] }),
                "fields[1].name",
            ),
            (
                json!({ "fields": [{ "name": "a", "type": "integer", "value": "x" }] }),
                "fields[0].value",
            ),
            (
                json!({ "fields": [{ "name": "a", "type": "boolean", "value": 1 }] }),
                "fields[0].value",
            ),
        ];
        for (c, path) in cases {
            let d = build(c.clone()).err().expect("fails");
            assert_eq!(
                d.location.path.map(|p| p.to_string()).as_deref(),
                Some(path),
                "{c}"
            );
        }
    }
}
