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

use arrow_array::{ArrayRef, RecordBatch, UInt64Array};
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

use super::{DEFAULT_SEPARATOR, GroupConfig, Op};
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
    io: NodeIo,
    config: &GroupConfig,
    sorted: bool,
    memory: usize,
    spill: Option<PathBuf>,
) -> Result<(), Diagnostic> {
    let spec = Grouping {
        group: &config.group,
        sorted,
        memory,
        spill,
    };
    group_with(io, spec, |fields| {
        Ok(Plan {
            aggregates: aggregates(fields, config)?,
            hidden: Vec::new(),
            extra: None,
            finish: None,
        })
    })
    .await
}

/// How records are grouped, whatever is computed per group.
pub(crate) struct Grouping<'a> {
    /// Fields whose values make a group; empty: one group for everything.
    pub group: &'a [String],
    /// A group ends when the key changes (input sorted on the key).
    pub sorted: bool,
    /// Bytes the grouping may hold before spilling.
    pub memory: usize,
    /// Folder for spill files; the system temporary folder when `None`.
    pub spill: Option<PathBuf>,
}

/// What a grouping computes, planned from the incoming fields.
pub(crate) struct Plan {
    /// The values per group, each aliased to its output name.
    pub aggregates: Vec<Expr>,
    /// Hidden fields the aggregates read, added after the incoming ones.
    /// Names start with NUL so no definition can name them.
    pub hidden: Vec<Field>,
    /// Makes the `hidden` columns of each incoming batch.
    pub extra: Option<feed::Extra>,
    /// Applied to every outgoing batch of groups before it is sent.
    pub finish: Option<Finish>,
}

/// Last change to each batch of groups (e.g. a type conversion).
pub(crate) type Finish = Box<dyn FnMut(RecordBatch) -> Result<RecordBatch, Diagnostic> + Send>;

/// Groups everything from `io.input` per `spec`, computing what `plan`
/// returns for the incoming fields, and sends one record per group: the
/// group fields, then the aggregates. Nothing comes out of no input.
///
/// # Errors
/// What `plan` returns, a group field is missing, records change fields
/// midway, the hidden columns can't be made, an aggregate fails, the
/// grouping runs out of memory or disk.
pub(crate) async fn group_with(
    mut io: NodeIo,
    spec: Grouping<'_>,
    plan: impl FnOnce(&Schema) -> Result<Plan, Diagnostic>,
) -> Result<(), Diagnostic> {
    let Some(first) = io.input.recv().await else {
        return Ok(());
    };
    let fields = first.schema();
    let Plan {
        aggregates,
        hidden: own,
        extra: own_extra,
        mut finish,
    } = plan(&fields)?;
    let groups = groups(&fields, spec.group)?;
    let runs = spec.sorted && !spec.group.is_empty();
    let (mut hidden, mut extra) = hidden(runs, spec.group);
    if let Some(mut more) = own_extra {
        hidden.extend(own);
        extra = Box::new(move |b| {
            let mut columns = extra(b)?;
            columns.extend(more(b)?);
            Ok(columns)
        });
    }
    let (memory, spill) = (spec.memory, spec.spill);
    let (feed, wide, fault) = Feed::new(feed::from_input(io.input), first, hidden, extra);
    let mut out = execute(feed, wide, groups, aggregates, runs, memory, spill).await?;
    while let Some(b) = out.next().await {
        let mut b = b.map_err(|e| fault.or(&e, failed))?;
        if let Some(f) = finish.as_mut() {
            b = f(b)?;
        }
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
            let arg = a.field.as_deref().map(ident);
            Ok(aggregate(a.op, arg, ty, a.separator.as_deref())?.alias(&a.name))
        })
        .collect()
}

/// Ops that only work on numbers.
pub(crate) fn needs_number(op: Op) -> bool {
    matches!(op, Op::Sum | Op::Average | Op::Median | Op::StdDev)
}

/// The op as written in YAML.
pub(crate) fn op_name(op: Op) -> &'static str {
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

/// The DataFusion expression of `op` over `arg` (of type `ty`; `None`
/// for `count_rows`). `separator` is for `concat`. `first`, `last` and
/// `concat` follow arrival order.
pub(crate) fn aggregate(
    op: Op,
    arg: Option<Expr>,
    ty: Option<ValueType>,
    separator: Option<&str>,
) -> Result<Expr, Diagnostic> {
    let arg = || arg.clone().unwrap_or_else(|| lit(1));
    let arrival = || vec![Sort::new(ident(SEQ), true, false)];
    let built = |e: datafusion::error::Result<Expr>| e.map_err(|e| failed(&e));
    Ok(match op {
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
            let sep = separator.unwrap_or(DEFAULT_SEPARATOR);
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
