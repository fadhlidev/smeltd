//! Pieces of a lookup that need no connection: binding incoming fields,
//! picking rows, and the messages.

use std::sync::Arc;

use arrow_array::{ArrayRef, UInt32Array};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use arrow_select::take::take;
use pgpq::ArrowToPostgresBinaryEncoder;
use smeltd_core::{Diagnostic, KeyPath};
use smeltd_spec::suggest;

use super::Checked;
use crate::nodes::file_read::arrow_problem;
use crate::nodes::postgres::copy::encoder;
use crate::nodes::postgres::fields::FieldColumn;
use crate::nodes::postgres::plan::{Plan, TableColumn};
use crate::pipeline::Rejection;

/// Column of the key table holding the record's place in its batch.
pub(super) const ROW: &str = "smeltd_row";

/// The work for one set of incoming fields.
pub(super) struct Bound {
    /// Key fields to key columns.
    pub(super) plan: Plan,
    /// Fields of the staged batches: the keys plus [`ROW`].
    pub(super) staged: SchemaRef,
    /// Encoder of `staged` batches.
    pub(super) encoder: ArrowToPostgresBinaryEncoder,
    /// Fields of the records sent on: incoming plus added.
    pub(super) out: SchemaRef,
}

/// Binds the keys of `c` to the `table` columns for incoming `input`, and
/// the fields sent on (`input` plus `added`).
///
/// # Errors
/// A key field or column that doesn't bind, or an added field the records
/// already have.
pub(super) fn bind(
    c: &Checked,
    table: &[TableColumn],
    added: &SchemaRef,
    input: &SchemaRef,
) -> Result<Bound, Diagnostic> {
    let picks = FieldColumn::picks(&c.keys, "keys", false);
    let plan = Plan::new(&picks, table, &c.table.name, input)?;
    let mut staged: Vec<Field> = plan
        .schema
        .fields()
        .iter()
        .map(|f| f.as_ref().clone())
        .collect();
    staged.push(Field::new(ROW, DataType::Int32, false));
    let staged = Arc::new(Schema::new(staged));
    let mut jsonb = plan.jsonb.clone();
    jsonb.push(false);
    let encoder = encoder(&staged, &jsonb)?;
    let out = sent_schema(c, added, input)?;
    Ok(Bound {
        plan,
        staged,
        encoder,
        out,
    })
}

/// The fields sent on: `input` plus `added`.
///
/// # Errors
/// An added field the records already have, at its `values` item.
pub(super) fn sent_schema(
    c: &Checked,
    added: &SchemaRef,
    input: &SchemaRef,
) -> Result<SchemaRef, Diagnostic> {
    for (i, v) in c.values.iter().enumerate() {
        if input.index_of(v.name()).is_ok() {
            return Err(Diagnostic::error(format!(
                "The records already have a field \"{}\". Give the added one another \"name\".",
                v.name()
            ))
            .at_path(KeyPath::root().key("values").index(i).key("name")));
        }
    }
    let out = input
        .fields()
        .iter()
        .chain(added.fields())
        .cloned()
        .collect::<Vec<_>>();
    Ok(Arc::new(Schema::new(out)))
}

/// Rows of a batch of `n` records not listed in `rejected` (sorted).
pub(super) fn kept_rows(n: usize, rejected: &[Rejection]) -> Vec<u32> {
    let mut skip = rejected.iter().map(|r| r.row).peekable();
    (0_u32..)
        .take(n)
        .filter(|&i| {
            if skip.peek() == Some(&(i as usize)) {
                skip.next();
                return false;
            }
            true
        })
        .collect()
}

/// `columns` at `rows` (null rows give null values).
///
/// # Errors
/// Only on a bug: rows come from the batch.
pub(super) fn pick(columns: &[ArrayRef], rows: &UInt32Array) -> Result<Vec<ArrayRef>, Diagnostic> {
    columns
        .iter()
        .map(|c| take(c, rows, None).map_err(arrow_problem))
        .collect()
}

/// Config path of item `i` of list `key`, at its `column`.
pub(super) fn at(key: &str, i: usize) -> KeyPath {
    KeyPath::root().key(key).index(i).key("column")
}

/// Table column `name`, or an error at `at` suggesting a close name.
pub(super) fn column<'a>(
    table: &'a [TableColumn],
    name: &str,
    table_name: &str,
    at: &KeyPath,
) -> Result<&'a TableColumn, Diagnostic> {
    table.iter().find(|c| c.name == name).ok_or_else(|| {
        Diagnostic::error(format!(
            "Table \"{table_name}\" has no column \"{name}\".{}",
            suggest::hint(name, table.iter().map(|c| c.name.as_str()))
        ))
        .at_path(at.clone())
    })
}

/// Failure for record `row` matching several rows under `multiple: fail`.
pub(super) fn several(c: &Checked, row: u32) -> Diagnostic {
    Diagnostic::error(format!(
        "Several rows of table \"{}\" match the key of record {} of a batch.",
        c.table.name,
        row + 1
    ))
    .with_detail("Set \"multiple: first\" to take the first of them.")
    .at_path(KeyPath::root().key("multiple"))
}
