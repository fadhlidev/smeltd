//! How one set of incoming fields becomes the output: built once per schema,
//! applied per batch.

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use arrow_array::{ArrayRef, BooleanArray, RecordBatch, RecordBatchOptions};
use arrow_schema::{Field, Schema, SchemaRef};
use arrow_select::filter::filter_record_batch;
use smeltd_core::{Diagnostic, KeyPath};
use smeltd_spec::suggest;

use super::{Pick, SelectValuesConfig};
use crate::pipeline::Rejection;
use crate::types::{self, Converter};

/// One output column.
struct Column {
    /// Index of the incoming column.
    source: usize,
    /// Incoming field name, for rejections.
    name: String,
    /// Conversion, when the type changes.
    convert: Option<Conversion>,
}

/// A type change of one column.
struct Conversion {
    /// Prepared converter.
    converter: Converter,
    /// Mask, for messages about bad values.
    mask: Option<String>,
}

/// Output layout for one set of incoming fields.
pub(super) struct Plan {
    /// Incoming fields the plan was built for.
    input: SchemaRef,
    /// Output fields.
    output: SchemaRef,
    /// Output columns in order.
    columns: Vec<Column>,
}

impl Plan {
    /// Lays out the output of `config` for records with `input` fields.
    ///
    /// # Errors
    /// A named field that doesn't exist, two output fields with one name, or
    /// a type change that can't be made (paths point into the config).
    pub(super) fn new(config: &SelectValuesConfig, input: &SchemaRef) -> Result<Self, Diagnostic> {
        let root = KeyPath::root();
        for (i, name) in config.remove.iter().enumerate() {
            find(input, name, root.clone().key("remove").index(i))?;
        }
        let removed: HashSet<&str> = config.remove.iter().map(String::as_str).collect();
        let mut fields = Vec::new();
        let mut columns = Vec::new();
        let mut picked = HashSet::new();
        for (i, p) in config.fields.iter().flatten().enumerate() {
            let at = root.clone().key("fields").index(i);
            let source = find(input, &p.name, at.clone().key("name"))?;
            picked.insert(source);
            let (field, column) = pick(input.field(source), source, p, &at)?;
            fields.push(field);
            columns.push(column);
        }
        if config.fields.is_none() || config.keep_rest {
            for (source, f) in input.fields().iter().enumerate() {
                if picked.contains(&source) || removed.contains(f.name().as_str()) {
                    continue;
                }
                if fields.iter().any(|o: &Field| o.name() == f.name()) {
                    return Err(Diagnostic::error(format!(
                        "A picked field is renamed to \"{}\", which is also an incoming field kept by keep_rest.",
                        f.name()
                    ))
                    .with_detail("rename it to another name, or add the incoming field to remove")
                    .at_path(root.key("keep_rest")));
                }
                fields.push(f.as_ref().clone());
                columns.push(Column {
                    source,
                    name: f.name().clone(),
                    convert: None,
                });
            }
        }
        Ok(Self {
            input: input.clone(),
            output: Arc::new(Schema::new(fields)),
            columns,
        })
    }

    /// True when the plan was built for these incoming fields.
    pub(super) fn fits(&self, schema: &SchemaRef) -> bool {
        Arc::ptr_eq(&self.input, schema) || *self.input == **schema
    }

    /// The output of `batch`, without the records that had a value not
    /// fitting its new type; those come back as rejections (one per record,
    /// naming the first bad field), rows counted in `batch`.
    ///
    /// # Errors
    /// A column that can't be converted at all, or Arrow refusing the batch.
    pub(super) fn apply(
        &self,
        batch: &RecordBatch,
    ) -> Result<(RecordBatch, Vec<Rejection>), Diagnostic> {
        let mut bad: BTreeMap<usize, Rejection> = BTreeMap::new();
        let mut arrays: Vec<ArrayRef> = Vec::with_capacity(self.columns.len());
        for c in &self.columns {
            let array = batch.column(c.source);
            let Some(conv) = &c.convert else {
                arrays.push(array.clone());
                continue;
            };
            let (out, bad_values) = conv
                .converter
                .convert_lenient(array)
                .map_err(|d| d.with_detail(format!("field `{}`", c.name)))?;
            for b in bad_values {
                bad.entry(b.row).or_insert_with(|| {
                    let message = b.to_diagnostic(conv.mask.as_deref()).summary;
                    Rejection::new(b.row, "bad_value", message).on_field(&c.name)
                });
            }
            arrays.push(out);
        }
        let options = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
        let out = RecordBatch::try_new_with_options(self.output.clone(), arrays, &options)
            .map_err(arrow_problem)?;
        if bad.is_empty() {
            return Ok((out, Vec::new()));
        }
        let keep: BooleanArray = (0..batch.num_rows())
            .map(|r| Some(!bad.contains_key(&r)))
            .collect();
        let out = filter_record_batch(&out, &keep).map_err(arrow_problem)?;
        Ok((out, bad.into_values().collect()))
    }
}

/// Output field and column for one picked field found at `source`.
fn pick(
    incoming: &Field,
    source: usize,
    p: &Pick,
    at: &KeyPath,
) -> Result<(Field, Column), Diagnostic> {
    let name = p.output_name();
    let column = |convert| Column {
        source,
        name: p.name.clone(),
        convert,
    };
    let Some(ty) = p.ty else {
        return Ok((incoming.clone().with_name(name), column(None)));
    };
    let target = types::field(name, ty, p.scale);
    let same = types::value_type(incoming) == Some(ty)
        && incoming.data_type() == target.data_type()
        && p.format == types::Format::default();
    if same {
        return Ok((incoming.clone().with_name(name), column(None)));
    }
    let converter = Converter::new(incoming.data_type(), ty, p.scale, &p.format)
        .map_err(|d| d.with_detail(format!("field `{}`", p.name)).under(at))?;
    let convert = Conversion {
        converter,
        mask: p.format.mask.clone(),
    };
    Ok((target, column(Some(convert))))
}

/// Index of the incoming field `name`, or an error at `at` with a suggestion.
fn find(input: &Schema, name: &str, at: KeyPath) -> Result<usize, Diagnostic> {
    input.index_of(name).map_err(|_| {
        let names = input.fields().iter().map(|f| f.name().as_str());
        Diagnostic::error(format!(
            "The records have no field \"{name}\".{}",
            suggest::hint(name, names)
        ))
        .with_detail(format!(
            "incoming fields: {}",
            input
                .fields()
                .iter()
                .map(|f| f.name().as_str())
                .collect::<Vec<_>>()
                .join(", ")
        ))
        .at_path(at)
    })
}

/// Wraps an Arrow error (a bug: layouts are built to match).
fn arrow_problem(e: arrow_schema::ArrowError) -> Diagnostic {
    Diagnostic::error("The records could not be reshaped.").with_detail(e.to_string())
}
