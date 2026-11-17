//! Rewriting text fields with DataFusion expressions, in place or into new
//! fields. Shared by the nodes that change text (`string_operations`,
//! `replace_in_string`, ...): each describes its rewrites as expressions over
//! the source field, this module checks the fields and runs them.

use std::collections::HashSet;
use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch, RecordBatchOptions};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use datafusion::common::{Column, DFSchema};
use datafusion::logical_expr::{Expr, col};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::prelude::SessionContext;
use smeltd_core::{Diagnostic, KeyPath};
use smeltd_spec::suggest::hint;

/// One rewrite of a text field.
pub(crate) struct Rewrite {
    /// Incoming text field.
    pub field: String,
    /// New field for the result; `None` changes `field` in place.
    pub out: Option<String>,
    /// The new value, built over [`source`]`(field)`.
    pub expr: Expr,
    /// Config path of the entry; errors point at its `field` or `out`.
    pub at: KeyPath,
}

/// The incoming field `name` as an expression (case kept, nothing parsed).
pub(crate) fn source(name: &str) -> Expr {
    col(Column::new_unqualified(name))
}

/// Checks names of rewrite entries before any data is seen: `field` and
/// `out` not empty, and no field written twice. `entries` gives
/// `(field, out)` per entry, in config order under `root`.
///
/// # Errors
/// The first mistake, at `root[i].field` or `root[i].out`.
pub(crate) fn check_targets<'a>(
    entries: impl IntoIterator<Item = (&'a str, Option<&'a str>)>,
    root: &KeyPath,
) -> Result<(), Diagnostic> {
    let mut targets = HashSet::new();
    for (i, (field, out)) in entries.into_iter().enumerate() {
        let at = root.clone().index(i);
        if field.trim().is_empty() {
            return Err(Diagnostic::error("\"field\" can't be empty.").at_path(at.key("field")));
        }
        let (target, key) = match out {
            Some(o) => (o, "out"),
            None => (field, "field"),
        };
        if target.trim().is_empty() {
            return Err(Diagnostic::error("\"out\" can't be empty.").at_path(at.key("out")));
        }
        if !targets.insert(target) {
            return Err(Diagnostic::error(format!(
                "\"{target}\" is written twice. Put all its changes in one entry."
            ))
            .at_path(at.key(key)));
        }
    }
    Ok(())
}

/// Where an output column comes from.
enum Slot {
    /// Incoming column at this index, shared.
    Input(usize),
    /// Result of this expression.
    Computed(Arc<dyn PhysicalExpr>),
}

/// Rewrites bound to one set of incoming fields.
pub(crate) struct Plan {
    /// Incoming fields this plan was built for.
    input: SchemaRef,
    /// Output fields.
    output: SchemaRef,
    /// One per output field.
    slots: Vec<Slot>,
}

impl Plan {
    /// Plans every rewrite against `input`.
    ///
    /// # Errors
    /// A missing or non-text field, an `out` the records already use, or an
    /// expression DataFusion refuses for these types (at the entry).
    pub fn new(
        rewrites: &[Rewrite],
        ctx: &SessionContext,
        input: &SchemaRef,
    ) -> Result<Self, Diagnostic> {
        let df = DFSchema::try_from(input.clone()).map_err(planning)?;
        let mut fields: Vec<Field> = input.fields().iter().map(|f| f.as_ref().clone()).collect();
        let mut slots: Vec<Slot> = (0..fields.len()).map(Slot::Input).collect();
        for r in rewrites {
            let at_source = text_field(input, &r.field, &r.at)?;
            let unusable = |e| planning(e).at_path(r.at.clone());
            let expr = ctx
                .create_physical_expr(r.expr.clone(), &df)
                .map_err(unusable)?;
            let ty = expr.data_type(input).map_err(unusable)?;
            let slot = Slot::Computed(expr);
            match &r.out {
                None => {
                    fields[at_source] = Field::new(&r.field, ty, true);
                    slots[at_source] = slot;
                }
                Some(out) => {
                    if input.field_with_name(out).is_ok() {
                        return Err(Diagnostic::error(format!(
                            "The records already have a field \"{out}\"."
                        ))
                        .with_detail("leave out \"out\" to change the field in place")
                        .at_path(r.at.clone().key("out")));
                    }
                    fields.push(Field::new(out, ty, true));
                    slots.push(slot);
                }
            }
        }
        Ok(Self {
            input: input.clone(),
            output: Arc::new(Schema::new_with_metadata(fields, input.metadata().clone())),
            slots,
        })
    }

    /// True when this plan was built for these incoming fields.
    pub fn fits(&self, input: &SchemaRef) -> bool {
        Arc::ptr_eq(&self.input, input) || *self.input == **input
    }

    /// `batch` with the rewrites applied; other columns are shared.
    ///
    /// # Errors
    /// DataFusion failing on a column (not expected for valid text).
    pub fn apply(&self, batch: &RecordBatch) -> Result<RecordBatch, Diagnostic> {
        let rows = batch.num_rows();
        let columns = self
            .slots
            .iter()
            .map(|s| match s {
                Slot::Input(i) => Ok(batch.column(*i).clone()),
                Slot::Computed(e) => e
                    .evaluate(batch)
                    .and_then(|v| v.into_array(rows))
                    .map_err(failed),
            })
            .collect::<Result<Vec<ArrayRef>, _>>()?;
        let options = RecordBatchOptions::new().with_row_count(Some(rows));
        RecordBatch::try_new_with_options(self.output.clone(), columns, &options).map_err(failed)
    }
}

/// Index of the text field `name`, or an error at `at.field`.
fn text_field(input: &SchemaRef, name: &str, at: &KeyPath) -> Result<usize, Diagnostic> {
    let at = at.clone().key("field");
    let Ok(i) = input.index_of(name) else {
        let names = input.fields().iter().map(|f| f.name().as_str());
        return Err(Diagnostic::error(format!(
            "There is no field \"{name}\" here.{}",
            hint(name, names)
        ))
        .at_path(at));
    };
    let ty = input.field(i).data_type();
    if !matches!(
        ty,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
    ) {
        return Err(Diagnostic::error(format!(
            "\"{name}\" is not text, so it can't be changed here."
        ))
        .with_detail(format!(
            "its type is {ty}; convert it with select_values first"
        ))
        .at_path(at));
    }
    Ok(i)
}

/// Planning errors: a config mistake DataFusion catches, or a bug in the node.
fn planning(e: impl std::fmt::Display) -> Diagnostic {
    Diagnostic::error("The text changes could not be prepared.").with_detail(e.to_string())
}

/// Evaluation errors.
fn failed(e: impl std::fmt::Display) -> Diagnostic {
    Diagnostic::error("The text changes failed.").with_detail(e.to_string())
}
