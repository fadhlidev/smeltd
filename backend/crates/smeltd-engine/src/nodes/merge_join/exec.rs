//! The join itself: each input feeds DataFusion's sort-merge join through
//! its own partition, checked for order on the way in. The join keeps only
//! the records of the current key, spilling above the memory limit.

use std::path::PathBuf;
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::{Field, Schema, SchemaRef};
use datafusion::common::{JoinType, NullEquality};
use datafusion::error::DataFusionError;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::{LexOrdering, PhysicalExprRef, PhysicalSortExpr};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::joins::SortMergeJoinExec;
use datafusion::physical_plan::streaming::StreamingTableExec;
use datafusion::prelude::SessionConfig;
use futures_util::StreamExt as _;
use smeltd_core::{Diagnostic, KeyPath};

use super::order::{ORDER, Sorted};
use super::{Join, LEFT, MergeJoinConfig, RIGHT};
use crate::nodes::feed::{self, Fault, Feed};
use crate::nodes::keys::find;
use crate::pipeline::{BATCH_ROWS, Input, NodeIo, Output};

/// Joins the `left` and `right` inputs of `io` per `config`, holding at
/// most `memory` bytes before spilling to `spill`.
///
/// # Errors
/// A key names no field, key types differ, field names clash, an input is
/// out of order or changes fields, the join runs out of memory or disk.
pub async fn join(
    mut io: NodeIo,
    config: &MergeJoinConfig,
    memory: usize,
    spill: Option<PathBuf>,
) -> Result<(), Diagnostic> {
    let mut left = io.info.take(LEFT);
    let mut right = io.info.take(RIGHT);
    // Both at once: a node feeding both sides may fill one link first.
    let (l, r) = tokio::join!(left.recv(), right.recv());
    let keeps = |side| match config.join {
        Join::Full => true,
        Join::Left => side == LEFT,
        Join::Right => side == RIGHT,
        Join::Inner => false,
    };
    let (l, r) = match (l, r) {
        (Some(l), Some(r)) => (l, r),
        (None, None) => return Ok(()),
        (Some(l), None) => return pass(l, left, keeps(LEFT), &mut io.output).await,
        (None, Some(r)) => {
            let r = rename(&r, config.right_prefix.as_deref())?;
            return pass(r, right, keeps(RIGHT), &mut io.output).await;
        }
    };
    let prefix = config.right_prefix.clone();
    let r = rename(&r, prefix.as_deref())?;
    clash(&l.schema(), &r.schema(), prefix.is_some())?;
    let on = keys(&l.schema(), &r.schema(), config)?;
    let (lfeed, lfault) = side(LEFT, &config.left_keys, "left_keys", left, l, None);
    let (rfeed, rfault) = side(RIGHT, &config.right_keys, "right_keys", right, r, prefix);
    let mut out = execute(lfeed, rfeed, on, config.join, memory, spill)?;
    while let Some(b) = out.next().await {
        let b = b.map_err(|e| lfault.or(&e, |e| rfault.or(e, failed)))?;
        if !io.output.send(b).await {
            break;
        }
    }
    Ok(())
}

/// Sends `first` and the rest of `input` as they are when `keep`, else
/// reads them away; used when the other side has no records at all.
async fn pass(
    first: RecordBatch,
    mut input: Input,
    keep: bool,
    output: &mut Output,
) -> Result<(), Diagnostic> {
    let mut next = Some(first);
    while let Some(b) = next {
        if keep && !output.send(b).await {
            break;
        }
        next = input.recv().await;
    }
    Ok(())
}

/// `b` with every field name prefixed by `prefix`, if any.
fn rename(b: &RecordBatch, prefix: Option<&str>) -> Result<RecordBatch, Diagnostic> {
    let Some(prefix) = prefix else {
        return Ok(b.clone());
    };
    let schema = b.schema();
    let fields: Vec<Field> = schema
        .fields()
        .iter()
        .map(|f| {
            f.as_ref()
                .clone()
                .with_name(format!("{prefix}{}", f.name()))
        })
        .collect();
    let renamed = Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()));
    RecordBatch::try_new(renamed, b.columns().to_vec())
        .map_err(|e| Diagnostic::error("Can't rename the right fields.").with_detail(e.to_string()))
}

/// Fails when a right field (after the prefix) is named like a left one.
fn clash(left: &Schema, right: &Schema, prefixed: bool) -> Result<(), Diagnostic> {
    let Some(f) = right
        .fields()
        .iter()
        .find(|f| left.field_with_name(f.name()).is_ok())
    else {
        return Ok(());
    };
    let advice = if prefixed {
        "Pick another \"right_prefix\"."
    } else {
        "Set \"right_prefix\" to rename the right fields."
    };
    Err(Diagnostic::error(format!(
        "Both inputs have a field \"{}\". {advice}",
        f.name()
    ))
    .at_path(KeyPath::root().key("right_prefix")))
}

/// The key column pairs, checked: each named field exists and both sides
/// of a pair have the same type.
fn keys(
    left: &Schema,
    right: &Schema,
    config: &MergeJoinConfig,
) -> Result<Vec<(PhysicalExprRef, PhysicalExprRef)>, Diagnostic> {
    let mut on = Vec::with_capacity(config.left_keys.len());
    for (i, (l, r)) in config.left_keys.iter().zip(&config.right_keys).enumerate() {
        let li = find(left, l, KeyPath::root().key("left_keys").index(i))?;
        let at = KeyPath::root().key("right_keys").index(i);
        // The right fields carry the prefix by now; messages use the
        // names as configured.
        let prefixed = format!("{}{r}", config.right_prefix.as_deref().unwrap_or_default());
        let ri = find(right, &prefixed, at.clone())?;
        let (lt, rt) = (left.field(li).data_type(), right.field(ri).data_type());
        if lt != rt {
            return Err(Diagnostic::error(format!(
                "The keys \"{l}\" ({lt}) and \"{r}\" ({rt}) have different types. Convert one first."
            ))
            .at_path(at));
        }
        let lc: PhysicalExprRef = Arc::new(Column::new(left.field(li).name(), li));
        let rc: PhysicalExprRef = Arc::new(Column::new(right.field(ri).name(), ri));
        on.push((lc, rc));
    }
    Ok(on)
}

/// One input as a feed, checked for key order on the way in. Batches
/// after the first are renamed with `prefix`, as the first already is, so
/// the keys are looked up under their prefixed names.
fn side(
    name: &'static str,
    keys: &[String],
    key: &str,
    input: Input,
    first: RecordBatch,
    prefix: Option<String>,
) -> (Feed, Fault) {
    let p = prefix.as_deref().unwrap_or_default();
    let names: Vec<String> = keys.iter().map(|k| format!("{p}{k}")).collect();
    let mut sorted = Sorted::new(name, &names, KeyPath::root().key(key));
    let source = feed::from_input(input);
    let source = match prefix {
        None => source,
        // Renaming only swaps the fields: it can't fail on the same columns.
        Some(p) => source
            .map(move |b| rename(&b, Some(&p)).unwrap_or(b))
            .boxed(),
    };
    let check: feed::Extra = Box::new(move |b| {
        sorted.check(b)?;
        Ok(Vec::new())
    });
    let (feed, _, fault) = Feed::new(source, first, Vec::new(), check);
    (feed, fault)
}

/// Plans the sort-merge join over the two feeds and starts it.
fn execute(
    left: Feed,
    right: Feed,
    on: Vec<(PhysicalExprRef, PhysicalExprRef)>,
    join: Join,
    memory: usize,
    spill: Option<PathBuf>,
) -> Result<SendableRecordBatchStream, Diagnostic> {
    let runtime = feed::runtime(memory, spill).map_err(|e| failed(&e))?;
    let config = SessionConfig::new().with_batch_size(BATCH_ROWS);
    let ctx = Arc::new(
        TaskContext::default()
            .with_session_config(config)
            .with_runtime(runtime),
    );
    let (lkeys, rkeys): (Vec<_>, Vec<_>) = on.iter().cloned().unzip();
    let left = table(left, lkeys)?;
    let right = table(right, rkeys)?;
    let join_type = match join {
        Join::Inner => JoinType::Inner,
        Join::Left => JoinType::Left,
        Join::Right => JoinType::Right,
        Join::Full => JoinType::Full,
    };
    let options = vec![ORDER; on.len()];
    SortMergeJoinExec::try_new(
        left,
        right,
        on,
        None,
        join_type,
        options,
        NullEquality::NullEqualsNothing,
    )
    .and_then(|j| j.execute(0, ctx))
    .map_err(|e| failed(&e))
}

/// `feed` as a plan declared sorted on `keys`.
fn table(feed: Feed, keys: Vec<PhysicalExprRef>) -> Result<Arc<dyn ExecutionPlan>, Diagnostic> {
    use datafusion::physical_plan::streaming::PartitionStream as _;
    let schema: SchemaRef = feed.schema().clone();
    let sort = keys.into_iter().map(|k| PhysicalSortExpr::new(k, ORDER));
    let ordering = LexOrdering::new(sort).expect("at least one key");
    let exec =
        StreamingTableExec::try_new(schema, vec![Arc::new(feed)], None, [ordering], false, None)
            .map_err(|e| failed(&e))?;
    Ok(Arc::new(exec))
}

/// A join failure, worded for the user.
fn failed(e: &DataFusionError) -> Diagnostic {
    feed::failed("join", e)
}
