//! A [`StringOperationsConfig`] bound to one set of incoming fields: one
//! DataFusion expression per changed field, and the output layout.

use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch, RecordBatchOptions};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use datafusion::common::{Column, DFSchema};
use datafusion::functions::expr_fn as f;
use datafusion::logical_expr::{Expr, col, lit, when};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::prelude::SessionContext;
use smeltd_core::{Diagnostic, KeyPath};
use smeltd_spec::suggest::hint;

use super::{Case, Digits, FieldOps, Pad, Side, StringOperationsConfig, Trim};

/// Where an output column comes from.
enum Slot {
    /// Incoming column at this index, shared.
    Input(usize),
    /// Result of this expression.
    Computed(Arc<dyn PhysicalExpr>),
}

/// The config bound to one set of incoming fields.
pub struct Plan {
    /// Incoming fields this plan was built for.
    input: SchemaRef,
    /// Output fields.
    output: SchemaRef,
    /// One per output field.
    slots: Vec<Slot>,
}

impl Plan {
    /// Plans every entry against `input`.
    ///
    /// # Errors
    /// A missing or non-text field, or an `out` the records already use.
    pub fn new(
        config: &StringOperationsConfig,
        ctx: &SessionContext,
        input: &SchemaRef,
    ) -> Result<Self, Diagnostic> {
        let root = KeyPath::root().key("fields");
        let df = DFSchema::try_from(input.clone()).map_err(planning)?;
        let mut fields: Vec<Field> = input.fields().iter().map(|f| f.as_ref().clone()).collect();
        let mut slots: Vec<Slot> = (0..fields.len()).map(Slot::Input).collect();
        for (i, ops) in config.fields.iter().enumerate() {
            let at = root.clone().index(i);
            let source = source(input, &ops.field, &at)?;
            let expr = ctx
                .create_physical_expr(expression(ops), &df)
                .map_err(planning)?;
            let ty = expr.data_type(input).map_err(planning)?;
            let field = Field::new(ops.target(), ty, true);
            let slot = Slot::Computed(expr);
            match &ops.out {
                None => {
                    fields[source] = field;
                    slots[source] = slot;
                }
                Some(out) => {
                    if input.field_with_name(out).is_ok() {
                        return Err(Diagnostic::error(format!(
                            "The records already have a field \"{out}\"."
                        ))
                        .with_detail("leave out \"out\" to change the field in place")
                        .at_path(at.key("out")));
                    }
                    fields.push(field);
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

    /// `batch` with the operations applied.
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

/// Index of the text field `name`, or a pointed error.
fn source(input: &SchemaRef, name: &str, at: &KeyPath) -> Result<usize, Diagnostic> {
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
            "\"{name}\" is not text, so string operations don't apply."
        ))
        .with_detail(format!(
            "its type is {ty}; convert it with select_values first"
        ))
        .at_path(at));
    }
    Ok(i)
}

/// The operations of `ops` as one expression, in order trim, digits, case, pad.
fn expression(ops: &FieldOps) -> Expr {
    let mut e = col(Column::new_unqualified(&ops.field));
    if let Some(t) = ops.trim {
        e = match t {
            Trim::Left => f::ltrim(vec![e]),
            Trim::Right => f::rtrim(vec![e]),
            Trim::Both => f::btrim(vec![e]),
        };
    }
    if let Some(d) = ops.digits {
        let pattern = match d {
            Digits::Only => "[^0-9]",
            Digits::Remove => "[0-9]",
        };
        e = f::regexp_replace(e, lit(pattern), lit(""), Some(lit("g")));
    }
    if let Some(c) = ops.case {
        e = match c {
            Case::Upper => f::upper(e),
            Case::Lower => f::lower(e),
            Case::Title => f::initcap(e),
        };
    }
    if let Some(p) = &ops.pad {
        e = pad(e, p);
    }
    e
}

/// Pads `e` up to `p.length`; `lpad`/`rpad` alone would cut longer values.
fn pad(e: Expr, p: &Pad) -> Expr {
    let length = lit(i64::from(p.length));
    let args = vec![e.clone(), length.clone(), lit(p.with.as_str())];
    let padded = match p.side {
        Side::Left => f::lpad(args),
        Side::Right => f::rpad(args),
    };
    // Built from known-good parts; `otherwise` only fails on a missing `when`.
    when(f::character_length(e.clone()).gt_eq(length), e)
        .otherwise(padded)
        .expect("case has a when branch")
}

/// Planning errors, which mean a bug here rather than a config mistake.
fn planning(e: impl std::fmt::Display) -> Diagnostic {
    Diagnostic::error("The string operations could not be prepared.").with_detail(e.to_string())
}

/// Evaluation errors.
fn failed(e: impl std::fmt::Display) -> Diagnostic {
    Diagnostic::error("The string operations failed.").with_detail(e.to_string())
}
