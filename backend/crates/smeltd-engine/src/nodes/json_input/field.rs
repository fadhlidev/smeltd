//! `json_input` reading documents from a text field of incoming records.

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{ArrayRef, RecordBatch, UInt32Array};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use arrow_select::filter::filter_record_batch;
use arrow_select::take::take;
use smeltd_core::{Diagnostic, KeyPath};
use smeltd_spec::suggest::hint;

use super::Prepared;
use super::extract::{self, Columns};
use crate::nodes::file_read::{arrow_problem, keep_mask};
use crate::nodes::plan_cache::PlanCache;
use crate::pipeline::{BATCH_ROWS, Node, NodeFuture, NodeIo, Rejection};

/// Runnable `json_input` over a field.
pub(super) struct FieldReader {
    /// Name of the field holding the documents.
    pub(super) field: String,
    /// Paths and typing.
    pub(super) prepared: Prepared,
}

/// What a batch with given fields needs, built once per layout.
struct Plan {
    /// Index of the document field.
    source: usize,
    /// Incoming fields then the new ones, as text: the records as read.
    raw: SchemaRef,
    /// Incoming fields then the new ones, typed.
    output: SchemaRef,
}

impl Plan {
    /// Finds the document field in `input` and lays out the output.
    ///
    /// # Errors
    /// No such field, a field that isn't text, or a new field whose name
    /// the records already have.
    fn new(r: &FieldReader, input: &SchemaRef) -> Result<Self, Diagnostic> {
        let root = KeyPath::root();
        let Ok(source) = input.index_of(&r.field) else {
            let names = input.fields().iter().map(|f| f.name().as_str());
            return Err(Diagnostic::error(format!(
                "There is no field \"{}\" here.{}",
                r.field,
                hint(&r.field, names)
            ))
            .at_path(root.key("source_field")));
        };
        if input.field(source).data_type() != &DataType::Utf8 {
            return Err(Diagnostic::error(format!(
                "\"{}\" must be a text field to hold JSON documents.",
                r.field
            ))
            .at_path(root.key("source_field")));
        }
        for (i, name) in r.prepared.names.iter().enumerate() {
            if input.index_of(name).is_ok() {
                return Err(Diagnostic::error(format!(
                    "The records already have a field \"{name}\"."
                ))
                .at_path(root.clone().key("fields").index(i).key("name")));
            }
        }
        let typing = &r.prepared.typing;
        let joined = |extra: &[Arc<Field>]| {
            let fields: Vec<Arc<Field>> = input.fields().iter().chain(extra).cloned().collect();
            Arc::new(Schema::new_with_metadata(fields, input.metadata().clone()))
        };
        Ok(Self {
            source,
            raw: joined(typing.raw_schema().fields()),
            output: joined(typing.output_fields()),
        })
    }
}

/// Records of one incoming batch after querying its documents.
struct Expanded {
    /// Incoming record of each new record.
    parents: Vec<u32>,
    /// Text of the new fields.
    columns: Columns,
    /// Incoming records whose document failed.
    rejected: Vec<Rejection>,
}

/// Why a document gave no records.
struct Problem {
    /// Error code for the rejected record.
    code: &'static str,
    /// Message, detail included.
    message: String,
}

impl Problem {
    /// Problem `code` described by `d`.
    fn new(code: &'static str, d: Diagnostic) -> Self {
        let message = match d.detail {
            Some(detail) => format!("{} ({detail})", d.summary),
            None => d.summary,
        };
        Self { code, message }
    }
}

impl FieldReader {
    /// Queries the document of every record of `batch`. A missing or null
    /// document, or one finding nothing, gives one record of nulls.
    fn expand(&self, batch: &RecordBatch, source: usize) -> Expanded {
        let p = &self.prepared;
        let docs = batch.column(source).as_string::<i32>();
        let mut out = Expanded {
            parents: Vec::with_capacity(batch.num_rows()),
            columns: Columns::new(p.paths.len()),
            rejected: Vec::new(),
        };
        let what = format!("\"{}\"", self.field);
        for (row, text) in docs.iter().enumerate() {
            let parent = u32::try_from(row).unwrap_or(u32::MAX);
            let found = match text {
                None => Ok(0),
                Some(t) => self.query(t, &what, &mut out.columns),
            };
            match found {
                Ok(0) => {
                    out.columns.append_nulls();
                    out.parents.push(parent);
                }
                Ok(n) => out.parents.extend(std::iter::repeat_n(parent, n)),
                Err(Problem { code, message }) => {
                    out.rejected
                        .push(Rejection::new(row, code, message).on_field(&self.field));
                }
            }
        }
        out
    }

    /// Parses one document (`what` names it) and appends its records to
    /// `columns`; returns how many.
    ///
    /// # Errors
    /// The document isn't JSON (`bad_json`) or its paths don't line up
    /// (`bad_layout`); nothing is appended.
    fn query(&self, text: &str, what: &str, columns: &mut Columns) -> Result<usize, Problem> {
        let p = &self.prepared;
        let doc = extract::parse(text.as_bytes(), what).map_err(|d| Problem::new("bad_json", d))?;
        extract::extract(&doc, &p.paths, &p.names, columns)
            .map_err(|d| Problem::new("bad_layout", d))
    }

    /// Handles one incoming batch: failed documents to the error link, the
    /// new records (typed) on, those with bad values to the error link.
    /// `made` counts new records so far, for messages. `false` once nothing
    /// downstream listens.
    ///
    /// # Errors
    /// Rejections with no error link, or Arrow refusing a batch.
    async fn handle(
        &self,
        batch: &RecordBatch,
        plan: &Plan,
        io: &mut NodeIo,
        made: &mut u64,
    ) -> Result<bool, Diagnostic> {
        let mut e = self.expand(batch, plan.source);
        if !e.rejected.is_empty() && !io.output.reject(batch, &e.rejected).await? {
            return Ok(false);
        }
        let indices = UInt32Array::from(std::mem::take(&mut e.parents));
        let mut kept: Vec<ArrayRef> = batch
            .columns()
            .iter()
            .map(|c| take(c.as_ref(), &indices, None).map_err(arrow_problem))
            .collect::<Result<_, _>>()?;
        let text: Vec<ArrayRef> = e
            .columns
            .0
            .iter_mut()
            .map(|b| Arc::new(b.finish()) as ArrayRef)
            .collect();
        let typing = &self.prepared.typing;
        let text_batch =
            RecordBatch::try_new(typing.raw_schema(), text.clone()).map_err(arrow_problem)?;
        let (typed, bad) = typing.columns(&text_batch, *made + 1, None)?;
        *made += indices.len() as u64;
        let raw_cols: Vec<ArrayRef> = kept.iter().cloned().chain(text).collect();
        let raw = RecordBatch::try_new(plan.raw.clone(), raw_cols).map_err(arrow_problem)?;
        kept.extend(typed);
        let mut out = RecordBatch::try_new(plan.output.clone(), kept).map_err(arrow_problem)?;
        if !bad.is_empty() {
            out = filter_record_batch(&out, &keep_mask(&bad)).map_err(arrow_problem)?;
            let rejected: Vec<Rejection> = bad.into_iter().flatten().collect();
            if !io.output.reject(&raw, &rejected).await? {
                return Ok(false);
            }
        }
        let mut start = 0;
        while start < out.num_rows() {
            let len = BATCH_ROWS.min(out.num_rows() - start);
            if !io.output.send(out.slice(start, len)).await {
                return Ok(false);
            }
            start += len;
        }
        Ok(true)
    }
}

impl Node for FieldReader {
    /// Expands every incoming batch.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            let mut plans = PlanCache::default();
            let mut made = 0;
            while let Some(batch) = io.input.recv().await {
                let plan = plans.get(batch.schema_ref(), |s| Plan::new(&self, s))?;
                if !self.handle(&batch, plan, &mut io, &mut made).await? {
                    break;
                }
            }
            Ok(())
        })
    }
}
