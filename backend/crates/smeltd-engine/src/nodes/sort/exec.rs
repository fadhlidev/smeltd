//! The sort itself: incoming batches feed DataFusion's `SortExec`, which
//! sorts in memory and spills sorted runs to disk above the memory limit,
//! then merges them. The sorted batches go out as they are produced.
//!
//! DataFusion's sort is not stable, so a hidden sequence number is appended
//! to every record and used as the last key: records with equal keys come
//! out in arrival order. It is dropped before sending.

use std::path::PathBuf;
use std::sync::Arc;

use arrow_array::{ArrayRef, UInt64Array};
use arrow_schema::{DataType, Field, Schema, SortOptions};
use datafusion::error::DataFusionError;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::{LexOrdering, PhysicalSortExpr};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::streaming::StreamingTableExec;
use datafusion::prelude::SessionConfig;
use futures_util::StreamExt as _;
use smeltd_core::{Diagnostic, KeyPath};

use super::{Nulls, Order, SortKey};
use crate::nodes::feed::{self, Feed};
use crate::nodes::keys::find;
use crate::pipeline::{BATCH_ROWS, NodeIo};

/// Name of the hidden sequence field. The NUL keeps it apart from any
/// field a definition can name.
const SEQ: &str = "\0seq";

/// Most memory reserved up front for the final merge (DataFusion's default).
const MERGE_RESERVE: usize = 10 * 1024 * 1024;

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
    let mut next = 0u64;
    let numbering: feed::Extra = Box::new(move |b| {
        let rows = b.num_rows() as u64;
        let seq: ArrayRef = Arc::new(UInt64Array::from_iter_values(next..next + rows));
        next += rows;
        Ok(vec![seq])
    });
    let hidden = vec![Field::new(SEQ, DataType::UInt64, false)];
    let (feed, wide, fault) = Feed::new(feed::from_input(io.input), first, hidden, numbering);
    let mut sorted = execute(wide, feed, ordering, memory, spill)?;
    let seq = fields.fields().len();
    while let Some(b) = sorted.next().await {
        let mut b = b.map_err(|e| fault.or(&e, failed))?;
        b.remove_column(seq);
        if !io.output.send(b).await {
            break;
        }
    }
    Ok(())
}

/// Builds the sort plan over `feed` and starts it.
fn execute(
    wide: arrow_schema::SchemaRef,
    feed: Feed,
    ordering: LexOrdering,
    memory: usize,
    spill: Option<PathBuf>,
) -> Result<SendableRecordBatchStream, Diagnostic> {
    let runtime = feed::runtime(memory, spill).map_err(|e| failed(&e))?;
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
        let index = find(
            fields,
            &key.name,
            KeyPath::root().key("fields").index(i).key("name"),
        )?;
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

/// A sort failure, worded for the user.
fn failed(e: &DataFusionError) -> Diagnostic {
    feed::failed("sort", e)
}
