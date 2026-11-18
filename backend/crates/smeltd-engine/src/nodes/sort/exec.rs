//! The sort itself: incoming batches feed DataFusion's `SortExec`, which
//! sorts in memory and spills sorted runs to disk above the memory limit,
//! then merges them. The sorted batches go out as they are produced.
//!
//! DataFusion's sort is not stable, so a hidden sequence number is appended
//! to every record and used as the last key: records with equal keys come
//! out in arrival order. It is dropped before sending.

use std::fmt;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, PoisonError};

use arrow_array::{ArrayRef, RecordBatch, UInt64Array};
use arrow_schema::{DataType, Field, Schema, SchemaRef, SortOptions};
use datafusion::error::DataFusionError;
use datafusion::execution::memory_pool::FairSpillPool;
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::{LexOrdering, PhysicalSortExpr};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::streaming::{PartitionStream, StreamingTableExec};
use datafusion::prelude::SessionConfig;
use futures_util::StreamExt as _;
use smeltd_core::{Diagnostic, KeyPath};
use smeltd_spec::suggest;

use super::{Nulls, Order, SortKey};
use crate::pipeline::{BATCH_ROWS, Input, NodeIo};

/// Name of the hidden sequence field. The NUL keeps it apart from any
/// field a definition can name.
const SEQ: &str = "\0seq";

/// Most memory reserved up front for the final merge (DataFusion's default).
const MERGE_RESERVE: usize = 10 * 1024 * 1024;

/// A problem found while feeding records in, kept so the node fails with it
/// instead of DataFusion's wrapped text.
type Fault = Arc<Mutex<Option<Diagnostic>>>;

/// Sorts everything from `io.input` by `keys` and sends it on, holding at
/// most `memory` bytes before spilling to `spill` (or the system temporary
/// folder).
///
/// # Errors
/// A key names no incoming field, records change fields midway, the sort
/// runs out of memory or disk.
pub async fn sort(
    mut io: NodeIo,
    keys: &[SortKey],
    memory: usize,
    spill: Option<PathBuf>,
) -> Result<(), Diagnostic> {
    let Some(first) = io.input.recv().await else {
        return Ok(());
    };
    let fields = first.schema();
    let ordering = ordering(&fields, keys)?;
    let wide = Arc::new(widen(&fields));
    let fault = Fault::default();
    let feed = Feed {
        schema: wide.clone(),
        source: Mutex::new(Some((io.input, first))),
        fault: fault.clone(),
    };
    let mut sorted = execute(wide, feed, ordering, memory, spill)?;
    let seq = fields.fields().len();
    while let Some(b) = sorted.next().await {
        let mut b = b.map_err(|e| take(&fault).unwrap_or_else(|| failed(&e)))?;
        b.remove_column(seq);
        if !io.output.send(b).await {
            break;
        }
    }
    Ok(())
}

/// Builds the sort plan over `feed` and starts it.
fn execute(
    wide: SchemaRef,
    feed: Feed,
    ordering: LexOrdering,
    memory: usize,
    spill: Option<PathBuf>,
) -> Result<SendableRecordBatchStream, Diagnostic> {
    let mut runtime =
        RuntimeEnvBuilder::new().with_memory_pool(Arc::new(FairSpillPool::new(memory)));
    if let Some(dir) = spill {
        runtime = runtime.with_temp_file_path(dir);
    }
    let runtime = runtime.build_arc().map_err(|e| failed(&e))?;
    let config = SessionConfig::new()
        .with_batch_size(BATCH_ROWS)
        .with_sort_spill_reservation_bytes(MERGE_RESERVE.min(memory / 4));
    let ctx = Arc::new(
        TaskContext::default()
            .with_session_config(config)
            .with_runtime(runtime),
    );
    let source = StreamingTableExec::try_new(wide, vec![Arc::new(feed)], None, [], false, None)
        .map_err(|e| failed(&e))?;
    SortExec::new(ordering, Arc::new(source))
        .execute(0, ctx)
        .map_err(|e| failed(&e))
}

/// The sort keys over `fields`, then the hidden sequence number.
fn ordering(fields: &Schema, keys: &[SortKey]) -> Result<LexOrdering, Diagnostic> {
    let mut exprs = Vec::with_capacity(keys.len() + 1);
    for (i, key) in keys.iter().enumerate() {
        let index = fields.index_of(&key.name).map_err(|_| {
            let names = fields.fields().iter().map(|f| f.name().as_str());
            Diagnostic::error(format!(
                "The records have no field \"{}\".{}",
                key.name,
                suggest::hint(&key.name, names)
            ))
            .at_path(KeyPath::root().key("fields").index(i).key("name"))
        })?;
        let options = SortOptions::new(key.order == Order::Descending, key.nulls == Nulls::First);
        exprs.push(PhysicalSortExpr::new(
            Arc::new(Column::new(&key.name, index)),
            options,
        ));
    }
    let seq = fields.fields().len();
    exprs.push(PhysicalSortExpr::new_default(Arc::new(Column::new(
        SEQ, seq,
    ))));
    Ok(LexOrdering::new(exprs).expect("at least the sequence key"))
}

/// `fields` plus the hidden sequence field.
fn widen(fields: &Schema) -> Schema {
    let mut all: Vec<Field> = fields.fields().iter().map(|f| f.as_ref().clone()).collect();
    all.push(Field::new(SEQ, DataType::UInt64, false));
    Schema::new_with_metadata(all, fields.metadata().clone())
}

/// The incoming records as the one partition the sort reads.
struct Feed {
    /// Incoming fields plus the sequence field.
    schema: SchemaRef,
    /// The input and its first batch; taken by the single `execute` call.
    source: Mutex<Option<(Input, RecordBatch)>>,
    /// Where a feeding problem is left for [`sort`] to report.
    fault: Fault,
}

impl fmt::Debug for Feed {
    /// Only the shape: the input itself has nothing to show.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Feed")
            .field("schema", &self.schema)
            .finish_non_exhaustive()
    }
}

impl PartitionStream for Feed {
    /// Fields of the batches [`Self::execute`] yields.
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    /// Streams the incoming batches, each with its sequence numbers. A
    /// second call (never made by a single-partition sort) yields nothing.
    fn execute(&self, _: Arc<TaskContext>) -> SendableRecordBatchStream {
        let source = self
            .source
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        let state = source.map(|(input, first)| Numbering {
            input,
            first: Some(first),
            next: 0,
            schema: self.schema.clone(),
            fault: self.fault.clone(),
        });
        let stream = futures_util::stream::unfold(state, |state| async move {
            let mut s = state?;
            let b = match s.first.take() {
                Some(b) => b,
                None => s.input.recv().await?,
            };
            let item = s.number(&b);
            Some((item, Some(s)))
        });
        Box::pin(RecordBatchStreamAdapter::new(self.schema.clone(), stream))
    }
}

/// Feeding state: what's left of the input and the next sequence number.
struct Numbering {
    /// Remaining incoming batches.
    input: Input,
    /// The batch read before the sort started.
    first: Option<RecordBatch>,
    /// Sequence number of the next record.
    next: u64,
    /// Fields of the batches yielded.
    schema: SchemaRef,
    /// Where a feeding problem is left.
    fault: Fault,
}

impl Numbering {
    /// `b` with its sequence numbers appended. Fails when `b`'s fields
    /// differ from the first batch's.
    fn number(&mut self, b: &RecordBatch) -> datafusion::error::Result<RecordBatch> {
        let width = self.schema.fields().len() - 1;
        let same = b.num_columns() == width
            && b.schema()
                .fields()
                .iter()
                .zip(self.schema.fields())
                .all(|(a, e)| a.name() == e.name() && a.data_type() == e.data_type());
        if !same {
            let d = Diagnostic::error(
                "The records changed fields midway. Every record into a sort must have the same fields.",
            );
            *self.fault.lock().unwrap_or_else(PoisonError::into_inner) = Some(d);
            return Err(DataFusionError::Execution("fields changed".into()));
        }
        let rows = b.num_rows() as u64;
        let seq: ArrayRef = Arc::new(UInt64Array::from_iter_values(self.next..self.next + rows));
        self.next += rows;
        let mut columns = b.columns().to_vec();
        columns.push(seq);
        Ok(RecordBatch::try_new(self.schema.clone(), columns)?)
    }
}

/// The feeding problem left in `fault`, if any.
fn take(fault: &Fault) -> Option<Diagnostic> {
    fault.lock().unwrap_or_else(PoisonError::into_inner).take()
}

/// A sort failure, worded for the user.
fn failed(e: &DataFusionError) -> Diagnostic {
    let detail = e.strip_backtrace();
    let summary = if matches!(e.find_root(), DataFusionError::ResourcesExhausted(_)) {
        "The sort ran out of memory. Raise \"memory_mb\"."
    } else if detail.contains("No space left") {
        "The sort ran out of disk space for temporary files. Free some space or set \"temp_folder\"."
    } else {
        "The records could not be sorted."
    };
    Diagnostic::error(summary).with_detail(detail)
}
