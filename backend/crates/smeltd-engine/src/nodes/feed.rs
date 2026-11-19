//! Incoming records as a DataFusion partition, shared by the nodes that
//! hand the whole input to a DataFusion operator (sort, grouping).
//!
//! The input is read lazily by the operator, so records flow through as
//! they arrive and the operator's own memory limit and spilling apply. Each
//! batch can get extra hidden columns (sequence numbers, run numbers) that
//! the node drops again before sending.

use std::fmt;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, PoisonError};

use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::{Field, Schema, SchemaRef};
use datafusion::error::DataFusionError;
use datafusion::execution::memory_pool::FairSpillPool;
use datafusion::execution::runtime_env::{RuntimeEnv, RuntimeEnvBuilder};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::streaming::PartitionStream;
use futures_util::StreamExt as _;
use futures_util::stream::BoxStream;
use smeltd_core::{Diagnostic, KeyPath};

use crate::pipeline::{Input, NodeIo};

/// Batches still to come into a feed, after the first.
pub(crate) type Source = BoxStream<'static, RecordBatch>;

/// The batches of `input`, as a [`Source`].
pub(crate) fn from_input(input: Input) -> Source {
    futures_util::stream::unfold(input, |mut i| async move { i.recv().await.map(|b| (b, i)) })
        .boxed()
}

/// Adds the hidden columns of one batch. Errors stop the feed and are
/// reported by the node as they are.
pub(crate) type Extra = Box<dyn FnMut(&RecordBatch) -> Result<Vec<ArrayRef>, Diagnostic> + Send>;

/// A problem found while feeding records in, kept so the node fails with it
/// instead of DataFusion's wrapped text.
#[derive(Clone, Default)]
pub(crate) struct Fault(Arc<Mutex<Option<Diagnostic>>>);

impl Fault {
    /// Leaves `d` for the node to report.
    fn set(&self, d: Diagnostic) {
        *self.0.lock().unwrap_or_else(PoisonError::into_inner) = Some(d);
    }

    /// The problem left, if any; `e` worded by `failed` otherwise.
    pub fn or(
        &self,
        e: &DataFusionError,
        failed: impl FnOnce(&DataFusionError) -> Diagnostic,
    ) -> Diagnostic {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
            .unwrap_or_else(|| failed(e))
    }
}

/// The incoming records as the one partition an operator reads.
pub(crate) struct Feed {
    /// Incoming fields plus the hidden ones.
    schema: SchemaRef,
    /// The input, its first batch and the hidden column maker; taken by the
    /// single `execute` call.
    source: Mutex<Option<(Source, RecordBatch, Extra)>>,
    /// Where a feeding problem is left.
    fault: Fault,
}

impl Feed {
    /// Partition over `first` (already read) then `input`, each batch widened with `hidden` fields made by `extra`.
    /// Returns it with the widened fields and the fault slot to check when
    /// the operator fails.
    pub fn new(
        input: Source,
        first: RecordBatch,
        hidden: Vec<Field>,
        extra: Extra,
    ) -> (Self, SchemaRef, Fault) {
        let fields = first.schema();
        // Nullable whatever the first batch says: a later batch of the
        // same fields may hold nulls where the first had none.
        let mut all: Vec<Field> = fields
            .fields()
            .iter()
            .map(|f| f.as_ref().clone().with_nullable(true))
            .collect();
        all.extend(hidden);
        let schema = Arc::new(Schema::new_with_metadata(all, fields.metadata().clone()));
        let fault = Fault::default();
        let feed = Self {
            schema: schema.clone(),
            source: Mutex::new(Some((input, first, extra))),
            fault: fault.clone(),
        };
        (feed, schema, fault)
    }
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

    /// Streams the incoming batches with their hidden columns. A second
    /// call (never made by a single-partition plan) yields nothing.
    fn execute(&self, _: Arc<TaskContext>) -> SendableRecordBatchStream {
        let source = self
            .source
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        let state = source.map(|(input, first, extra)| Feeding {
            width: first.num_columns(),
            input,
            first: Some(first),
            extra,
            schema: self.schema.clone(),
            fault: self.fault.clone(),
        });
        let stream = futures_util::stream::unfold(state, |state| async move {
            let mut s = state?;
            let b = match s.first.take() {
                Some(b) => b,
                None => s.input.next().await?,
            };
            let item = s.widen(&b);
            Some((item, Some(s)))
        });
        Box::pin(RecordBatchStreamAdapter::new(self.schema.clone(), stream))
    }
}

/// Feeding state: what's left of the input.
struct Feeding {
    /// Remaining incoming batches.
    input: Source,
    /// The batch read before the operator started.
    first: Option<RecordBatch>,
    /// Makes the hidden columns.
    extra: Extra,
    /// Number of incoming fields.
    width: usize,
    /// Fields of the batches yielded.
    schema: SchemaRef,
    /// Where a feeding problem is left.
    fault: Fault,
}

impl Feeding {
    /// `b` with its hidden columns. Fails when `b`'s fields differ from the
    /// first batch's, or the hidden columns can't be made.
    fn widen(&mut self, b: &RecordBatch) -> datafusion::error::Result<RecordBatch> {
        let stop = |fault: &Fault, d: Diagnostic| {
            fault.set(d);
            DataFusionError::Execution("feed stopped".into())
        };
        let same = b.num_columns() == self.width
            && b.schema()
                .fields()
                .iter()
                .zip(self.schema.fields())
                .all(|(a, e)| a.name() == e.name() && a.data_type() == e.data_type());
        if !same {
            return Err(stop(
                &self.fault,
                Diagnostic::error(
                    "The records changed fields midway. Every record into this node must have the same fields.",
                ),
            ));
        }
        let extra = (self.extra)(b).map_err(|d| stop(&self.fault, d))?;
        let mut columns = b.columns().to_vec();
        columns.extend(extra);
        Ok(RecordBatch::try_new(self.schema.clone(), columns)?)
    }
}

/// DataFusion runtime holding at most `memory` bytes before spilling to
/// `spill` (or the system temporary folder).
///
/// # Errors
/// The runtime can't be set up (reported through `failed`).
pub(crate) fn runtime(
    memory: usize,
    spill: Option<PathBuf>,
) -> datafusion::error::Result<Arc<RuntimeEnv>> {
    let mut runtime =
        RuntimeEnvBuilder::new().with_memory_pool(Arc::new(FairSpillPool::new(memory)));
    if let Some(dir) = spill {
        runtime = runtime.with_temp_file_path(dir);
    }
    runtime.build_arc()
}

/// Resolves the spill folder `folder` (config key `temp_folder`), which
/// must exist: a missing one would be created by DataFusion, hiding a typo.
///
/// # Errors
/// The path can't be resolved or is not a folder.
pub(crate) fn spill_dir(io: &NodeIo, folder: &str) -> Result<PathBuf, Diagnostic> {
    let at = KeyPath::root().key("temp_folder");
    let dir = io.vars.locate(folder).map_err(|d| d.at_path(at.clone()))?;
    if dir.is_dir() {
        Ok(dir)
    } else {
        Err(Diagnostic::error(format!(
            "Can't find the folder \"{folder}\" for temporary files. Create it or pick another one."
        ))
        .with_detail(format!("{} is not a folder", dir.display()))
        .at_path(at))
    }
}

/// A DataFusion failure of `what` ("sort", "grouping"), worded for the
/// user: out of memory and out of disk get their own advice.
pub(crate) fn failed(what: &str, e: &DataFusionError) -> Diagnostic {
    let detail = e.strip_backtrace();
    let summary = if matches!(e.find_root(), DataFusionError::ResourcesExhausted(_)) {
        format!("The {what} ran out of memory. Raise \"memory_mb\".")
    } else if detail.contains("No space left") {
        format!(
            "The {what} ran out of disk space for temporary files. Free some space or set \"temp_folder\"."
        )
    } else {
        format!("The {what} failed.")
    };
    Diagnostic::error(summary).with_detail(detail)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Out of memory and out of disk get their own advice, anything else a
    /// plain summary; the detail keeps DataFusion's text.
    #[test]
    fn words_failures() {
        let oom = DataFusionError::ResourcesExhausted("pool".into());
        assert!(failed("sort", &oom).summary.contains("out of memory"));
        let disk = DataFusionError::Execution("No space left on device".into());
        assert!(failed("grouping", &disk).summary.contains("disk space"));
        let other = DataFusionError::Execution("boom".into());
        let d = failed("grouping", &other);
        assert_eq!(d.summary, "The grouping failed.");
        assert!(d.detail.as_deref().is_some_and(|t| t.contains("boom")));
    }
}
