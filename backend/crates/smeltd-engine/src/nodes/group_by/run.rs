//! The grouping itself: incoming batches feed a DataFusion aggregate over a
//! streaming table, so DataFusion's accumulators, memory limit and spilling
//! apply.
//!
//! Two hidden fields are added to every record:
//! - `\0seq`, the arrival number. The table is declared sorted on it, so
//!   `first`, `last` and `concat` follow arrival order without a sort.
//! - `\0run` (sorted mode), a number that goes up each time the key
//!   changes. Grouping on it first, with the table declared sorted on it,
//!   makes DataFusion close each group as soon as the next one starts.

use std::path::PathBuf;
use std::sync::Arc;

use arrow_array::{ArrayRef, UInt64Array};
use arrow_schema::{DataType, Field, Schema};
use datafusion::catalog::streaming::StreamingTable;
use datafusion::error::DataFusionError;
use datafusion::execution::SendableRecordBatchStream;
use datafusion::functions_aggregate::expr_fn::{
    avg, count, count_distinct, max, median, min, stddev, sum,
};
use datafusion::functions_aggregate::first_last::{first_value_udaf, last_value_udaf};
use datafusion::functions_aggregate::string_agg::string_agg_udaf;
use datafusion::logical_expr::expr::{NullTreatment, Sort};
use datafusion::logical_expr::{Expr, ExprFunctionExt as _};
use datafusion::prelude::{SessionConfig, SessionContext, cast, ident, lit};
use futures_util::StreamExt as _;
use smeltd_core::{Diagnostic, KeyPath};

use super::{Aggregate, DEFAULT_SEPARATOR, GroupConfig, Op};
use crate::nodes::feed::{self, Feed};
use crate::nodes::keys::{KeyRows, find};
use crate::pipeline::{BATCH_ROWS, NodeIo};
use crate::types::value_type;
use smeltd_core::ValueType;

/// Hidden arrival number. The NUL keeps it apart from any field a
/// definition can name.
const SEQ: &str = "\0seq";

/// Hidden run number (sorted mode).
const RUN: &str = "\0run";

/// Groups everything from `io.input` per `config` and sends one record per
/// group, holding at most `memory` bytes before spilling to `spill` (or
/// the system temporary folder). `sorted`: a group ends when the key
/// changes.
///
/// # Errors
/// A field is missing or of the wrong type, records change fields midway,
/// a whole-number sum overflows, the grouping runs out of memory or disk.
pub async fn group(
    mut io: NodeIo,
    config: &GroupConfig,
    sorted: bool,
    memory: usize,
    spill: Option<PathBuf>,
) -> Result<(), Diagnostic> {
    let Some(first) = io.input.recv().await else {
        return Ok(());
    };
    let fields = first.schema();
    let aggregates = aggregates(&fields, config)?;
    let groups = groups(&fields, &config.group)?;
    let runs = sorted && !config.group.is_empty();
    let (hidden, extra) = hidden(runs, &config.group);
    let (feed, wide, fault) = Feed::new(feed::from_input(io.input), first, hidden, extra);
    let mut out = execute(feed, wide, groups, aggregates, runs, memory, spill).await?;
    while let Some(b) = out.next().await {
        let b = b.map_err(|e| fault.or(&e, failed))?;
        if !io.output.send(b).await {
            break;
        }
    }
    Ok(())
}

/// The hidden fields and the maker of their values: the arrival number,
/// plus the run number when `runs`.
fn hidden(runs: bool, group: &[String]) -> (Vec<Field>, feed::Extra) {
    let mut fields = vec![Field::new(SEQ, DataType::UInt64, false)];
    let mut next = 0u64;
    let mut runner = runs.then(|| {
        fields.push(Field::new(RUN, DataType::UInt64, false));
        Runs::new(group)
    });
    let extra: feed::Extra = Box::new(move |b| {
        let rows = b.num_rows() as u64;
        let seq: ArrayRef = Arc::new(UInt64Array::from_iter_values(next..next + rows));
        next += rows;
        let mut columns = vec![seq];
        if let Some(r) = runner.as_mut() {
            columns.push(r.number(b)?);
        }
        Ok(columns)
    });
    (fields, extra)
}

/// Numbers runs of equal keys, across batches.
pub(super) struct Runs {
    /// Encodes the key fields.
    keys: KeyRows,
    /// Key of the last record seen, if any.
    prev: Option<Vec<u8>>,
    /// Number of the current run.
    run: u64,
    /// A record was numbered already.
    started: bool,
}

impl Runs {
    /// Runs keyed on `group`.
    pub(super) fn new(group: &[String]) -> Self {
        Self {
            keys: KeyRows::new(Some(group.to_vec()), KeyPath::root().key("group")),
            prev: None,
            run: 0,
            started: false,
        }
    }

    /// Run number of every record of `b`: unchanged while the key stays
    /// the same, one more each time it changes (or its type does).
    pub(super) fn number(&mut self, b: &arrow_array::RecordBatch) -> Result<ArrayRef, Diagnostic> {
        let (rows, reset) = self.keys.encode(b)?;
        if reset {
            // Keys of another type never equal the previous one.
            self.prev = None;
        }
        let mut numbers = Vec::with_capacity(rows.num_rows());
        for row in rows.iter() {
            let key = row.as_ref();
            if self.prev.as_deref() != Some(key) {
                if self.started {
                    self.run += 1;
                }
                self.started = true;
                let prev = self.prev.get_or_insert_with(Vec::new);
                prev.clear();
                prev.extend_from_slice(key);
            }
            numbers.push(self.run);
        }
        Ok(Arc::new(UInt64Array::from(numbers)))
    }
}

/// The group fields as expressions, checked against `fields`.
fn groups(fields: &Schema, group: &[String]) -> Result<Vec<Expr>, Diagnostic> {
    let at = KeyPath::root().key("group");
    group
        .iter()
        .enumerate()
        .map(|(i, name)| {
            find(fields, name, at.clone().index(i))?;
            Ok(ident(name))
        })
        .collect()
}

/// Every aggregate as an expression named after it, checked against
/// `fields`.
fn aggregates(fields: &Schema, config: &GroupConfig) -> Result<Vec<Expr>, Diagnostic> {
    let root = KeyPath::root().key("aggregates");
    config
        .aggregates
        .iter()
        .enumerate()
        .map(|(i, a)| {
            let at = root.clone().index(i).key("field");
            let field = match &a.field {
                Some(name) => Some(&fields.fields()[find(fields, name, at.clone())?]),
                None => None,
            };
            let ty = field.and_then(|f| value_type(f));
            let numeric = matches!(
                ty,
                Some(ValueType::Integer | ValueType::Number | ValueType::BigNumber)
            );
            if needs_number(a.op) && !numeric {
                return Err(Diagnostic::error(format!(
                    "\"{}\" needs a number field; \"{}\" is not one.",
                    op_name(a.op),
                    a.field.as_deref().unwrap_or_default()
                ))
                .at_path(at));
            }
            Ok(expr(a, ty)?.alias(&a.name))
        })
        .collect()
}

/// Ops that only work on numbers.
fn needs_number(op: Op) -> bool {
    matches!(op, Op::Sum | Op::Average | Op::Median | Op::StdDev)
}

/// The op as written in YAML.
pub(super) fn op_name(op: Op) -> &'static str {
    match op {
        Op::Sum => "sum",
        Op::Average => "average",
        Op::Median => "median",
        Op::StdDev => "std_dev",
        Op::Min => "min",
        Op::Max => "max",
        Op::First => "first",
        Op::Last => "last",
        Op::Count => "count",
        Op::CountDistinct => "count_distinct",
        Op::CountRows => "count_rows",
        Op::Concat => "concat",
    }
}

/// The DataFusion expression of `a` over a field of type `ty`.
fn expr(a: &Aggregate, ty: Option<ValueType>) -> Result<Expr, Diagnostic> {
    let arg = || ident(a.field.as_deref().unwrap_or_default());
    let arrival = || vec![Sort::new(ident(SEQ), true, false)];
    let built = |e: datafusion::error::Result<Expr>| e.map_err(|e| failed(&e));
    Ok(match a.op {
        // DataFusion's whole-number sum wraps on overflow; summing as a
        // 38-digit decimal and casting back fails instead.
        Op::Sum if ty == Some(ValueType::Integer) => cast(
            sum(cast(arg(), DataType::Decimal128(38, 0))),
            DataType::Int64,
        ),
        Op::Sum => sum(arg()),
        Op::Average => avg(arg()),
        Op::Median => median(arg()),
        Op::StdDev => stddev(arg()),
        Op::Min => min(arg()),
        Op::Max => max(arg()),
        Op::First => built(
            first_value_udaf()
                .call(vec![arg()])
                .order_by(arrival())
                .null_treatment(NullTreatment::IgnoreNulls)
                .build(),
        )?,
        Op::Last => built(
            last_value_udaf()
                .call(vec![arg()])
                .order_by(arrival())
                .null_treatment(NullTreatment::IgnoreNulls)
                .build(),
        )?,
        Op::Count => count(arg()),
        Op::CountDistinct => count_distinct(arg()),
        Op::CountRows => count(lit(1)),
        Op::Concat => {
            let sep = a.separator.as_deref().unwrap_or(DEFAULT_SEPARATOR);
            let text = cast(arg(), DataType::Utf8);
            let joined = built(
                string_agg_udaf()
                    .call(vec![text, lit(sep)])
                    .order_by(arrival())
                    .build(),
            )?;
            cast(joined, DataType::Utf8)
        }
    })
}

/// Plans the aggregate over `feed` and starts it.
async fn execute(
    feed: Feed,
    wide: arrow_schema::SchemaRef,
    groups: Vec<Expr>,
    aggregates: Vec<Expr>,
    runs: bool,
    memory: usize,
    spill: Option<PathBuf>,
) -> Result<SendableRecordBatchStream, Diagnostic> {
    let runtime = feed::runtime(memory, spill).map_err(|e| failed(&e))?;
    let config = SessionConfig::new()
        .with_batch_size(BATCH_ROWS)
        .with_target_partitions(1);
    let ctx = SessionContext::new_with_config_rt(config, runtime);
    let by_run = || Sort::new(ident(RUN), true, false);
    let by_seq = || Sort::new(ident(SEQ), true, false);
    // Both orders hold by construction: numbers only go up.
    let order = if runs {
        vec![by_run(), by_seq()]
    } else {
        vec![by_seq()]
    };
    let table = StreamingTable::try_new(wide, vec![Arc::new(feed)])
        .map_err(|e| failed(&e))?
        .with_sort_order(order);
    let mut keys = groups;
    if runs {
        keys.insert(0, ident(RUN));
    }
    let mut df = ctx
        .read_table(Arc::new(table))
        .and_then(|df| df.aggregate(keys, aggregates))
        .map_err(|e| failed(&e))?;
    if runs {
        // Groups come out in run order already: no sort, nothing held.
        df = df.drop_columns(&[RUN]).map_err(|e| failed(&e))?;
    }
    df.execute_stream().await.map_err(|e| failed(&e))
}

/// A grouping failure, worded for the user.
fn failed(e: &DataFusionError) -> Diagnostic {
    feed::failed("grouping", e)
}
