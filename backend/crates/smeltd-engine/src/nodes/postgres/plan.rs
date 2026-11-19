//! What a writing node does with one set of incoming fields: which field
//! goes to which column, and how its values are turned into the column's
//! type.

use std::sync::Arc;

use arrow_array::builder::FixedSizeBinaryBuilder;
use arrow_array::cast::AsArray as _;
use arrow_array::types::{Float32Type, Float64Type};
use arrow_array::{Array, ArrayRef, BooleanArray, RecordBatch};
use arrow_cast::{CastOptions, cast_with_options};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use arrow_select::filter::filter_record_batch;
use smeltd_core::{Diagnostic, KeyPath, ValueType};
use smeltd_spec::suggest;
use uuid::Uuid;

use super::Kind;
use crate::nodes::file_read::arrow_problem;
use crate::pipeline::Rejection;
use crate::types::{self, Converter, DEFAULT_SCALE, Format};

/// A column of the table, as the database describes it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct TableColumn {
    /// Column name.
    pub name: String,
    /// Type name as the driver reports it (`INT4`).
    pub type_name: String,
}

/// How values reach a column: the Arrow type the encoder writes for it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Target {
    /// Written as its smeltd type unchanged.
    Same,
    /// Narrowed to a smaller Arrow type that may not hold every value.
    Narrow(NarrowTo),
    /// Text parsed into a 16-byte uuid.
    Uuid,
}

/// Arrow types narrower than smeltd's own.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum NarrowTo {
    /// `int2`.
    Int16,
    /// `int4`.
    Int32,
    /// `float4`.
    Float32,
}

impl NarrowTo {
    /// The Arrow type.
    fn data_type(self) -> DataType {
        match self {
            Self::Int16 => DataType::Int16,
            Self::Int32 => DataType::Int32,
            Self::Float32 => DataType::Float32,
        }
    }
}

/// One field to write and the column it goes to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Pick {
    /// Incoming field.
    pub field: String,
    /// Column it goes to.
    pub column: String,
    /// Config path of the list item naming it (its `name` and `column`
    /// keys are below); `None` for fields written by default, whose
    /// problems point at `table`.
    pub at: Option<KeyPath>,
    /// True for a key: a record whose value is null is rejected
    /// (`null_key`), since it can't match any row.
    pub key: bool,
}

impl Pick {
    /// Every field of `input` to the column of its name, minus the fields
    /// named in `skip`.
    pub(crate) fn every(input: &Schema, skip: &[&str]) -> Vec<Self> {
        input
            .fields()
            .iter()
            .filter(|f| !skip.contains(&f.name().as_str()))
            .map(|f| Self {
                field: f.name().clone(),
                column: f.name().clone(),
                at: None,
                key: false,
            })
            .collect()
    }
}

/// One written column.
struct Column {
    /// Index of the incoming field.
    index: usize,
    /// Incoming field name, for messages.
    field: String,
    /// Column type name, for messages.
    type_name: String,
    /// Conversion to the column's smeltd type, when the field has another.
    convert: Option<Converter>,
    /// Last step to the encoder's type.
    target: Target,
    /// Null values are rejected.
    key: bool,
}

/// The work for one set of incoming fields.
pub(crate) struct Plan {
    /// Written columns, in order.
    columns: Vec<Column>,
    /// Fields of the batches handed to the encoder (named after columns).
    pub schema: SchemaRef,
    /// True when the column is `jsonb` (needs a version byte on the wire).
    pub jsonb: Vec<bool>,
}

/// A converted batch: records to write, their rejections, and the incoming
/// records that were written (to send on).
pub(crate) struct Converted {
    /// Records for the encoder.
    pub out: RecordBatch,
    /// Incoming records written, in order.
    pub passed: RecordBatch,
    /// Records that couldn't be converted, by incoming row.
    pub rejected: Vec<Rejection>,
}

/// Gives the smeltd type values take on their way into a table column
/// (and how they land there), from the column and the incoming field;
/// `None` for a column that can't be written.
pub(crate) type ColumnType<'a> = dyn Fn(&TableColumn, &Field) -> Option<(ValueType, Target)> + 'a;

impl Plan {
    /// Binds the `picks` to the `table` columns.
    ///
    /// # Errors
    /// A picked field missing from the records, a column missing from the
    /// table or of a type the node can't write, or a field whose type
    /// can't be turned into the column's.
    pub(crate) fn new(
        picks: &[Pick],
        table: &[TableColumn],
        table_name: &str,
        input: &Schema,
    ) -> Result<Self, Diagnostic> {
        Self::with_types(picks, table, table_name, input, &|col, _| {
            kind_of(&col.type_name).map(|(kind, target)| (kind.value_type(), target))
        })
    }

    /// As [`Plan::new`], with the smeltd type of each column (and the last
    /// step to it) given by `of` from the column and the incoming field, or
    /// `None` for a column that can't be written. Databases other than
    /// PostgreSQL name their types their own way.
    ///
    /// # Errors
    /// As [`Plan::new`].
    pub(crate) fn with_types(
        picks: &[Pick],
        table: &[TableColumn],
        table_name: &str,
        input: &Schema,
        of: &ColumnType<'_>,
    ) -> Result<Self, Diagnostic> {
        let keys: Vec<bool> = picks.iter().map(|p| p.key).collect();
        let picks: Vec<(usize, &str, KeyPath)> = picks
            .iter()
            .map(|p| {
                let (name_at, column_at) = match &p.at {
                    Some(at) => (at.clone().key("name"), at.clone().key("column")),
                    None => (KeyPath::root().key("table"), KeyPath::root().key("table")),
                };
                Ok((
                    find_field(input, &p.field, name_at)?,
                    p.column.as_str(),
                    column_at,
                ))
            })
            .collect::<Result<_, Diagnostic>>()?;
        let mut columns = Vec::with_capacity(picks.len());
        let mut out_fields = Vec::with_capacity(picks.len());
        let mut jsonb = Vec::with_capacity(picks.len());
        for ((index, name, at), key) in picks.into_iter().zip(keys) {
            let field = input.field(index);
            let col = find_column(table, name, table_name, field.name(), &at)?;
            let (ty, target) = of(col, field).ok_or_else(|| {
                Diagnostic::error(format!(
                    "Column \"{name}\" has the type {}, which can't be written.",
                    col.type_name.to_lowercase()
                ))
                .at_path(at.clone())
            })?;
            let convert = needs_convert(field.data_type(), types::value_type(field), ty)
                .then(|| {
                    Converter::new(field.data_type(), ty, None, &Format::default()).map_err(|d| {
                        d.with_detail(format!("field \"{}\" to column \"{name}\"", field.name()))
                            .at_path(at.clone())
                    })
                })
                .transpose()?;
            let data_type = match target {
                Target::Same if convert.is_none() => field.data_type().clone(),
                Target::Same => types::data_type(ty, Some(DEFAULT_SCALE)),
                Target::Narrow(n) => n.data_type(),
                Target::Uuid => DataType::FixedSizeBinary(16),
            };
            out_fields.push(Field::new(name, data_type, true));
            jsonb.push(col.type_name == "JSONB");
            columns.push(Column {
                index,
                field: field.name().clone(),
                type_name: col.type_name.to_lowercase(),
                convert,
                target,
                key,
            });
        }
        Ok(Self {
            columns,
            schema: Arc::new(Schema::new(out_fields)),
            jsonb,
        })
    }

    /// Column names, in order, for the copy statement.
    pub(crate) fn column_names(&self) -> impl Iterator<Item = &str> + Clone {
        self.schema.fields().iter().map(|f| f.name().as_str())
    }

    /// Converts `batch` for the encoder. Records with a value that doesn't
    /// fit its column are left out and listed as rejected.
    ///
    /// # Errors
    /// Only on a bug: conversions are checked when the plan is built.
    pub(crate) fn apply(&self, batch: &RecordBatch) -> Result<Converted, Diagnostic> {
        let mut rejected: Vec<Rejection> = Vec::new();
        let mut arrays: Vec<ArrayRef> = Vec::with_capacity(self.columns.len());
        for c in &self.columns {
            let mut array = batch.column(c.index).clone();
            if let Some(conv) = &c.convert {
                let (converted, bad) = conv.convert_lenient(&array)?;
                for b in bad {
                    rejected.push(
                        Rejection::new(b.row, "bad_value", b.to_diagnostic(None).summary)
                            .on_field(&c.field),
                    );
                }
                array = converted;
            }
            let (last, misfits) = finish(c.target, &array)?;
            for row in misfits {
                rejected.push(
                    Rejection::new(
                        row,
                        "bad_value",
                        format!("The value doesn't fit the {} column.", c.type_name),
                    )
                    .on_field(&c.field),
                );
            }
            if c.key && last.null_count() > 0 {
                for row in (0..last.len()).filter(|&i| last.is_null(i)) {
                    rejected.push(
                        Rejection::new(row, "null_key", "The key is empty, so it matches no row.")
                            .on_field(&c.field),
                    );
                }
            }
            arrays.push(last);
        }
        let out = RecordBatch::try_new(self.schema.clone(), arrays).map_err(arrow_problem)?;
        if rejected.is_empty() {
            return Ok(Converted {
                out,
                passed: batch.clone(),
                rejected,
            });
        }
        rejected.sort_by_key(|r| r.row);
        rejected.dedup_by_key(|r| r.row);
        let mut keep = vec![true; batch.num_rows()];
        for r in &rejected {
            keep[r.row] = false;
        }
        let keep = BooleanArray::from(keep);
        Ok(Converted {
            out: filter_record_batch(&out, &keep).map_err(arrow_problem)?,
            passed: filter_record_batch(batch, &keep).map_err(arrow_problem)?,
            rejected,
        })
    }
}

/// The kind of a column type name and the last step to its Arrow type,
/// or `None` for types the node can't write.
pub(crate) fn kind_of(type_name: &str) -> Option<(Kind, Target)> {
    let kind = Kind::of(type_name)?;
    let target = match kind {
        Kind::Int2 => Target::Narrow(NarrowTo::Int16),
        Kind::Int4 => Target::Narrow(NarrowTo::Int32),
        Kind::Float4 => Target::Narrow(NarrowTo::Float32),
        Kind::Uuid => Target::Uuid,
        _ => Target::Same,
    };
    Some((kind, target))
}

/// True when a field of Arrow type `dt` (smeltd type `from`) must be
/// converted to reach `to`. Decimals of any scale and timestamps of any
/// unit are written as they are.
fn needs_convert(dt: &DataType, from: Option<ValueType>, to: ValueType) -> bool {
    let native = match to {
        ValueType::Integer => dt == &DataType::Int64,
        ValueType::Number => dt == &DataType::Float64,
        ValueType::BigNumber => matches!(dt, DataType::Decimal128(..)),
        ValueType::Timestamp => matches!(
            dt,
            DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, _)
        ),
        ValueType::String => dt == &DataType::Utf8,
        ValueType::Json => dt == &DataType::Utf8 && from == Some(ValueType::Json),
        ValueType::Boolean | ValueType::Date | ValueType::Binary => {
            dt == &types::data_type(to, None)
        }
    };
    !native
}

/// The last step of a column's values to the encoder's type, with the rows
/// whose (non-null) value doesn't fit.
///
/// # Errors
/// Only on a bug: the source types are fixed by the plan.
fn finish(target: Target, array: &ArrayRef) -> Result<(ArrayRef, Vec<usize>), Diagnostic> {
    let out: ArrayRef = match target {
        Target::Same => return Ok((array.clone(), Vec::new())),
        Target::Narrow(n) => cast_with_options(array, &n.data_type(), &CastOptions::default())
            .map_err(arrow_problem)?,
        Target::Uuid => {
            let text = array.as_string::<i32>();
            let mut b = FixedSizeBinaryBuilder::with_capacity(text.len(), 16);
            for v in text {
                match v.and_then(|s| Uuid::parse_str(s).ok()) {
                    Some(u) => b.append_value(u.as_bytes()).map_err(arrow_problem)?,
                    None => b.append_null(),
                }
            }
            Arc::new(b.finish())
        }
    };
    if target == Target::Narrow(NarrowTo::Float32) {
        // Too big for float4 casts to infinity, not null: catch it here.
        let wide = array.as_primitive::<Float64Type>();
        let narrow = out.as_primitive::<Float32Type>();
        let misfits = (0..array.len())
            .filter(|&i| {
                wide.is_valid(i) && wide.value(i).is_finite() && narrow.value(i).is_infinite()
            })
            .collect();
        return Ok((out, misfits));
    }
    let misfits = if out.null_count() == array.null_count() {
        Vec::new()
    } else {
        (0..array.len())
            .filter(|&i| array.is_valid(i) && out.is_null(i))
            .collect()
    };
    Ok((out, misfits))
}

/// Index of the incoming field `name`, or an error at `at` suggesting a
/// close name.
fn find_field(input: &Schema, name: &str, at: KeyPath) -> Result<usize, Diagnostic> {
    input.index_of(name).map_err(|_| {
        let names = input.fields().iter().map(|f| f.name().as_str());
        Diagnostic::error(format!(
            "The records have no field \"{name}\".{}",
            suggest::hint(name, names)
        ))
        .at_path(at)
    })
}

/// The table column `name`, or an error at `at` suggesting a close name.
fn find_column<'a>(
    table: &'a [TableColumn],
    name: &str,
    table_name: &str,
    field: &str,
    at: &KeyPath,
) -> Result<&'a TableColumn, Diagnostic> {
    table.iter().find(|c| c.name == name).ok_or_else(|| {
        let names = table.iter().map(|c| c.name.as_str());
        Diagnostic::error(format!(
            "Table \"{table_name}\" has no column \"{name}\" for field \"{field}\".{}",
            suggest::hint(name, names)
        ))
        .at_path(at.clone())
    })
}
