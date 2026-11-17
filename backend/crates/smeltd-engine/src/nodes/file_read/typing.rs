//! Typing text values read from files: field lists, their checks, and the
//! conversion of all-text batches into typed ones.

use std::collections::HashSet;
use std::sync::Arc;

use arrow_array::{ArrayRef, BooleanArray, RecordBatch, RecordBatchOptions, StringArray};
use arrow_schema::{ArrowError, DataType, Field, Fields, Schema, SchemaRef};
use arrow_select::filter::filter_record_batch;
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath, ValueType};

use crate::pipeline::{BATCH_ROWS, NodeIo, Rejection};
use crate::types::{self, Converter, Format};

/// One field of a file node's `fields`.
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct TextField {
    /// Field name.
    pub name: String,
    /// Field type. Defaults to text.
    #[serde(rename = "type", default = "string_type")]
    pub ty: ValueType,
    /// Digits after the point, for `big_number`.
    #[serde(default)]
    pub scale: Option<i8>,
    /// How the text is read, e.g. `mask: "%d/%m/%Y"` for dates.
    #[serde(default)]
    pub format: Format,
    /// Characters the value takes in a fixed-width record. Only used by
    /// nodes reading fixed-width text.
    #[serde(default)]
    pub width: Option<usize>,
}

/// Default field type.
fn string_type() -> ValueType {
    ValueType::String
}

/// Checks the `fields` list (under the `fields` key): at least one field,
/// names set and unique, `scale` only on big numbers and in range, and
/// `width` set (above zero) exactly when the records are `fixed` width.
///
/// # Errors
/// The first problem, pointed at the key at fault.
pub(crate) fn check_fields(fields: &[TextField], fixed: bool) -> Result<(), Diagnostic> {
    if fields.is_empty() {
        return Err(Diagnostic::error(
            "\"fields\" needs at least one field, one per value in a record.",
        )
        .at_path(KeyPath::root().key("fields")));
    }
    let mut names = HashSet::new();
    for (i, f) in fields.iter().enumerate() {
        let at = KeyPath::root().key("fields").index(i);
        check_field(f, &at, &mut names)?;
        match (fixed, f.width) {
            (true, None | Some(0)) => {
                return Err(Diagnostic::error(
                    "\"width\" needs the number of characters the value takes (above 0).",
                )
                .at_path(at.key("width")));
            }
            (false, Some(_)) => {
                return Err(Diagnostic::error(
                    "\"width\" only applies to fixed-width records (format: fixed).",
                )
                .at_path(at.key("width")));
            }
            _ => {}
        }
    }
    Ok(())
}

/// Checks one field at `at`; `names` collects names seen so far.
fn check_field<'a>(
    f: &'a TextField,
    at: &KeyPath,
    names: &mut HashSet<&'a str>,
) -> Result<(), Diagnostic> {
    if f.name.trim().is_empty() {
        return Err(
            Diagnostic::error("\"name\" needs a field name.").at_path(at.clone().key("name"))
        );
    }
    if !names.insert(f.name.as_str()) {
        return Err(Diagnostic::error(format!(
            "\"{}\" is listed twice. Each field needs its own name.",
            f.name
        ))
        .at_path(at.clone().key("name")));
    }
    if let Some(s) = f.scale {
        if f.ty != ValueType::BigNumber {
            return Err(
                Diagnostic::error("\"scale\" only applies with type: big_number.")
                    .at_path(at.clone().key("scale")),
            );
        }
        if !(0..=i8::try_from(types::DECIMAL_PRECISION).unwrap_or(i8::MAX)).contains(&s) {
            return Err(Diagnostic::error(format!(
                "\"scale\" must be between 0 and {}.",
                types::DECIMAL_PRECISION
            ))
            .at_path(at.clone().key("scale")));
        }
    }
    Ok(())
}

/// How one field's text becomes its type.
struct Conversion {
    /// Prepared converter.
    converter: Converter,
    /// Mask, for messages about bad values.
    mask: Option<String>,
}

/// The file records come from: its name for messages and, when the node
/// adds a field naming it, that field's column (one batch long, sliced).
/// Made by [`Typing::origin`].
pub(crate) struct Origin {
    /// File name as shown to the user.
    name: String,
    /// `name` repeated for a full batch, when the output names the file.
    column: Option<ArrayRef>,
}

impl Origin {
    /// File name as shown to the user.
    pub(crate) fn name(&self) -> &str {
        &self.name
    }
}

/// Turns all-text batches into typed ones, rejecting records whose values
/// don't fit. Prepared once per node.
pub(crate) struct Typing {
    /// Field names, for messages.
    names: Vec<String>,
    /// Fields as parsed: every one text.
    raw: SchemaRef,
    /// Fields as sent: typed.
    output: SchemaRef,
    /// Per field, its conversion from text; `None` when it stays text.
    conversions: Vec<Option<Conversion>>,
    /// Whether the output ends with a field naming the file read.
    with_origin: bool,
}

impl Typing {
    /// Prepares every conversion of `fields` (already checked). With
    /// `origin_field`, the output gets one more text field holding the name
    /// of the file each record came from.
    ///
    /// # Errors
    /// A bad mask, pointed at `fields[i].format`.
    pub(crate) fn new(
        fields: &[TextField],
        origin_field: Option<&str>,
    ) -> Result<Self, Diagnostic> {
        let mut raw = Vec::with_capacity(fields.len());
        let mut output = Vec::with_capacity(fields.len());
        let mut conversions = Vec::with_capacity(fields.len());
        for (i, f) in fields.iter().enumerate() {
            raw.push(Field::new(&f.name, DataType::Utf8, true));
            output.push(types::field(&f.name, f.ty, f.scale));
            let plain = f.ty == ValueType::String && f.format == Format::default();
            conversions.push(if plain {
                None
            } else {
                let at = KeyPath::root().key("fields").index(i);
                let converter = Converter::new(&DataType::Utf8, f.ty, f.scale, &f.format)
                    .map_err(|d| d.under(&at))?;
                Some(Conversion {
                    converter,
                    mask: f.format.mask.clone(),
                })
            });
        }
        if let Some(name) = origin_field {
            output.push(Field::new(name, DataType::Utf8, false));
        }
        Ok(Self {
            with_origin: origin_field.is_some(),
            names: fields.iter().map(|f| f.name.clone()).collect(),
            raw: Arc::new(Schema::new(raw)),
            output: Arc::new(Schema::new(output)),
            conversions,
        })
    }

    /// Origin for records of the file `name`. The file name column, when
    /// the output has one, is built here once per file.
    pub(crate) fn origin(&self, name: String) -> Origin {
        let column = self.with_origin.then(|| {
            Arc::new(StringArray::from_iter_values(std::iter::repeat_n(
                name.as_str(),
                BATCH_ROWS,
            ))) as ArrayRef
        });
        Origin { name, column }
    }

    /// Layout of the batches to type: every field text.
    pub(crate) fn raw_schema(&self) -> SchemaRef {
        self.raw.clone()
    }

    /// Types the text values of `raw`. Returns the typed records that fit
    /// and one rejection per record that doesn't (first bad field), its
    /// message counting records from `first` (1-based) and naming the
    /// `origin` file when given.
    ///
    /// # Errors
    /// A column that can't be converted at all, or Arrow refusing the batch.
    fn convert(
        &self,
        raw: &RecordBatch,
        first: u64,
        origin: Option<&Origin>,
        marked: Vec<Option<Rejection>>,
    ) -> Result<(RecordBatch, Vec<Rejection>), Diagnostic> {
        let (columns, bad) = self.columns_marked(raw, first, origin, marked)?;
        let options = RecordBatchOptions::new().with_row_count(Some(raw.num_rows()));
        let typed = RecordBatch::try_new_with_options(self.output.clone(), columns, &options)
            .map_err(arrow_problem)?;
        if bad.is_empty() {
            return Ok((typed, Vec::new()));
        }
        let keep = keep_mask(&bad);
        let typed = filter_record_batch(&typed, &keep).map_err(arrow_problem)?;
        Ok((typed, bad.into_iter().flatten().collect()))
    }

    /// Fields as sent: typed, plus the file name field if any.
    pub(crate) fn output_fields(&self) -> &Fields {
        self.output.fields()
    }

    /// Typed columns of `raw`, every record kept, and per record its
    /// rejection if a value didn't fit (empty when all fit). Messages
    /// count records from `first` and name the `origin` file when given.
    ///
    /// # Errors
    /// A column that can't be converted at all.
    pub(crate) fn columns(
        &self,
        raw: &RecordBatch,
        first: u64,
        origin: Option<&Origin>,
    ) -> Result<(Vec<ArrayRef>, Vec<Option<Rejection>>), Diagnostic> {
        self.columns_marked(raw, first, origin, Vec::new())
    }

    /// [`Typing::columns`], starting from `marked`: records the reader
    /// already rejected (empty, or one entry per record). Those keep their
    /// own reason.
    fn columns_marked(
        &self,
        raw: &RecordBatch,
        first: u64,
        origin: Option<&Origin>,
        mut bad: Vec<Option<Rejection>>,
    ) -> Result<(Vec<ArrayRef>, Vec<Option<Rejection>>), Diagnostic> {
        let mut columns: Vec<ArrayRef> = Vec::with_capacity(self.conversions.len());
        for ((conv, array), name) in self.conversions.iter().zip(raw.columns()).zip(&self.names) {
            let Some(conv) = conv else {
                columns.push(array.clone());
                continue;
            };
            let (out, bad_values) = conv
                .converter
                .convert_lenient(array)
                .map_err(|d| d.with_detail(format!("field `{name}`")))?;
            for b in bad_values {
                if bad.is_empty() {
                    bad.resize(raw.num_rows(), None);
                }
                bad[b.row].get_or_insert_with(|| {
                    let summary = b.to_diagnostic(conv.mask.as_deref()).summary;
                    let record = first + b.row as u64;
                    let message = match origin {
                        Some(o) => format!(
                            "{} (record {record} of \"{}\")",
                            summary.trim_end_matches('.'),
                            o.name
                        ),
                        None => format!("{} (record {record})", summary.trim_end_matches('.')),
                    };
                    Rejection::new(b.row, "bad_value", message).on_field(name)
                });
            }
            columns.push(out);
        }
        if self.with_origin {
            let column = origin.and_then(|o| o.column.as_ref());
            let column =
                column.ok_or_else(|| Diagnostic::error("No file to name in the records."))?;
            columns.push(column.slice(0, raw.num_rows()));
        }
        Ok((columns, bad))
    }

    /// Sends the records of one all-text batch: typed ones on, bad ones to
    /// the error link. `read` counts records of the file so far and
    /// `origin` names the file, both for messages (and the file name field).
    /// `false` once nothing downstream listens.
    ///
    /// # Errors
    /// Bad values with no error link, or conversion failures.
    pub(crate) async fn emit(
        &self,
        raw: RecordBatch,
        io: &mut NodeIo,
        read: &mut u64,
        origin: Option<&Origin>,
    ) -> Result<bool, Diagnostic> {
        self.emit_marked(raw, io, read, origin, Vec::new()).await
    }

    /// [`Typing::emit`] for a batch where the reader already rejected some
    /// records: `marked` is empty, or holds one entry per record (`None`
    /// for records it kept). Marked records go to the error link with
    /// their own reason.
    ///
    /// # Errors
    /// Bad records with no error link, or conversion failures.
    pub(crate) async fn emit_marked(
        &self,
        raw: RecordBatch,
        io: &mut NodeIo,
        read: &mut u64,
        origin: Option<&Origin>,
        marked: Vec<Option<Rejection>>,
    ) -> Result<bool, Diagnostic> {
        let (typed, rejected) = self.convert(&raw, *read + 1, origin, marked)?;
        *read += raw.num_rows() as u64;
        if !rejected.is_empty() && !io.output.reject(&raw, &rejected).await? {
            return Ok(false);
        }
        Ok(typed.num_rows() == 0 || io.output.send(typed).await)
    }
}

/// Mask keeping the records without a rejection in `bad`.
pub(crate) fn keep_mask(bad: &[Option<Rejection>]) -> BooleanArray {
    bad.iter().map(|b| Some(b.is_none())).collect()
}

/// Wraps an Arrow error (a bug: layouts are built to match).
pub(crate) fn arrow_problem(e: ArrowError) -> Diagnostic {
    Diagnostic::error("The records could not be typed.").with_detail(e.to_string())
}
