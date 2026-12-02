//! Property tests that no node loses, duplicates or makes up records.
//!
//! Random records cut into random batches (empty ones included) go through
//! each built-in node with every port and an error link attached. What comes
//! out must account for every record that went in: the counters shown in the
//! run report add up (`records_in = records_out + records_error` for nodes
//! that pass records on one by one), the collected batches match the
//! counters, and the `id` of every incoming record turns up exactly once.
//! Nodes that are not one record in, one record out (sorts, joins, groups,
//! sources, writers) get the law that fits them, stated on each property.
//!
//! The number of cases is `PROPTEST_CASES` when set (`make test-release`
//! raises it), else [`DEFAULT_CASES`].

mod databases;
mod files;
mod lookups;
mod routing;
mod transforms;

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use arrow_schema::DataType;
use proptest::prelude::*;
use proptest::test_runner::TestCaseError;
use serde_json::Value;

use crate::Registry;
use crate::pipeline::{Detached, Node, run_detached_rejecting};
use crate::registry::ConfigMap;

/// Cases per property when `PROPTEST_CASES` is not set.
const DEFAULT_CASES: u32 = 32;

/// Text values the generated `s` field takes: numbers, words and blanks, so
/// typing nodes both convert and reject.
pub(super) const TEXTS: [&str; 7] = ["1", "2", "42", "-7", "x", "", "a b"];

/// One generated record before it gets its id: key `k` and text `s`.
pub(super) type Row = (Option<i64>, Option<&'static str>);

/// Proptest settings: `PROPTEST_CASES` cases when set, else [`DEFAULT_CASES`].
pub(super) fn config() -> ProptestConfig {
    let cases = std::env::var("PROPTEST_CASES")
        .ok()
        .and_then(|c| c.parse().ok())
        .unwrap_or(DEFAULT_CASES);
    ProptestConfig::with_cases(cases)
}

/// Random records: `k` in `0..5` or null, `s` from [`TEXTS`] or null.
pub(super) fn rows() -> impl Strategy<Value = Vec<Row>> {
    prop::collection::vec(
        (
            prop::option::of(0_i64..5),
            prop::option::of(prop::sample::select(TEXTS.as_slice())),
        ),
        0..120,
    )
}

/// Batch sizes to cut records into, used in turn; `0` makes an empty batch.
pub(super) fn sizes() -> impl Strategy<Value = Vec<usize>> {
    prop::collection::vec(0_usize..=40, 1..6)
}

/// `rows` as one batch of `id`, `k`, `s`, ids counting up from `first`.
pub(super) fn batch(rows: &[Row], first: i64) -> RecordBatch {
    let id: ArrayRef = Arc::new(Int64Array::from_iter_values((first..).take(rows.len())));
    let k: ArrayRef = Arc::new(rows.iter().map(|r| r.0).collect::<Int64Array>());
    let s: ArrayRef = Arc::new(rows.iter().map(|r| r.1).collect::<StringArray>());
    RecordBatch::try_from_iter([("id", id), ("k", k), ("s", s)]).expect("batch")
}

/// `rows` numbered from 0 and cut into batches of `sizes`, taken in turn.
/// After one pass over `sizes` an empty size takes the rest, so the cutting
/// ends; with no rows the result is one empty batch per size.
pub(super) fn batches(rows: &[Row], sizes: &[usize]) -> Vec<RecordBatch> {
    batches_from(rows, sizes, 0)
}

/// [`batches`] with ids counting up from `first`, to keep two streams apart.
pub(super) fn batches_from(rows: &[Row], sizes: &[usize], first: i64) -> Vec<RecordBatch> {
    let mut out = Vec::new();
    let (mut at, mut turn) = (0, 0);
    while at < rows.len() || turn < sizes.len() {
        let size = sizes[turn % sizes.len()];
        let n = if turn >= sizes.len() && size == 0 {
            rows.len() - at
        } else {
            size.min(rows.len() - at)
        };
        out.push(batch(
            &rows[at..at + n],
            first + i64::try_from(at).expect("small"),
        ));
        at += n;
        turn += 1;
    }
    out
}

/// Records across `batches`.
pub(super) fn count(batches: &[RecordBatch]) -> u64 {
    batches
        .iter()
        .map(|b| u64::try_from(b.num_rows()).expect("fits"))
        .sum()
}

/// Values of integer-like field `name` across `batches`, in order.
pub(super) fn column(batches: &[RecordBatch], name: &str) -> Vec<Option<i64>> {
    batches
        .iter()
        .flat_map(|b| {
            let c = b
                .column_by_name(name)
                .unwrap_or_else(|| panic!("no field {name}"));
            let c = arrow_cast::cast(c, &DataType::Int64).expect("integer field");
            c.as_primitive::<Int64Type>().iter().collect::<Vec<_>>()
        })
        .collect()
}

/// The `id` values of `batches`, in order; every record must have one.
pub(super) fn ids(batches: &[RecordBatch]) -> Vec<i64> {
    column(batches, "id")
        .into_iter()
        .map(|v| v.expect("every record has an id"))
        .collect()
}

/// Fresh empty folder for files of property `name`, under the temp folder.
pub(super) fn scratch(name: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!("smeltd-prop-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("scratch folder");
    dir
}

/// `rows` ordered by `k`, nulls last, as `sort` orders them by default.
pub(super) fn sorted(mut rows: Vec<Row>) -> Vec<Row> {
    rows.sort_by_key(|r| (r.0.is_none(), r.0));
    rows
}

/// Builds built-in node `ty` from a JSON object config.
pub(super) fn node(ty: &str, cfg: Value) -> Box<dyn Node> {
    let cfg: ConfigMap = serde_json::from_value(cfg).expect("object config");
    Registry::builtin()
        .build_node("n", ty, &cfg)
        .unwrap_or_else(|d| panic!("{ty}: {d}"))
}

/// Runs `f` to the end on a fresh single-thread runtime: proptest bodies
/// are plain functions.
pub(super) fn block_on<F: Future>(f: F) -> F::Output {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime")
        .block_on(f)
}

/// Runs node `ty` on `input` and the `info` streams, with an error link and
/// every port in `ports` linked. A failing node fails the case, named.
pub(super) fn run(
    ty: &str,
    cfg: Value,
    input: Option<&[RecordBatch]>,
    info: Vec<(&str, Vec<RecordBatch>)>,
    ports: &[&str],
) -> Result<Detached, TestCaseError> {
    block_on(run_async(ty, cfg, input, info, ports))
}

/// [`run`] inside a runtime that is already going, for properties that
/// also set up or read a database.
pub(super) async fn run_async(
    ty: &str,
    cfg: Value,
    input: Option<&[RecordBatch]>,
    info: Vec<(&str, Vec<RecordBatch>)>,
    ports: &[&str],
) -> Result<Detached, TestCaseError> {
    let input = input.map(<[RecordBatch]>::to_vec);
    run_detached_rejecting(node(ty, cfg), input, info, ports)
        .await
        .map_err(|d| TestCaseError::fail(format!("{ty} failed: {d}")))
}

/// Every record of `input` is accounted for by `d`: the counters say
/// in = out + error (`extra_in` more in, for records read from info
/// streams), the collected batches match the counters, and the ids sent and
/// rejected are exactly the ids in: none lost, none twice, none made up.
pub(super) fn conserved(
    ty: &str,
    d: &Detached,
    input: &[RecordBatch],
    extra_in: u64,
) -> Result<(), TestCaseError> {
    let n = count(input);
    prop_assert_eq!(d.records_in, n + extra_in, "{}: records in", ty);
    prop_assert_eq!(d.records_out, count(&d.batches), "{}: records out", ty);
    prop_assert_eq!(d.records_error, count(&d.rejected), "{}: rejected", ty);
    prop_assert_eq!(
        n,
        d.records_out + d.records_error,
        "{}: in = out + error",
        ty
    );
    let mut got = ids(&d.batches);
    got.extend(ids(&d.rejected));
    got.sort_unstable();
    let mut want = ids(input);
    want.sort_unstable();
    prop_assert_eq!(got, want, "{}: ids out and rejected", ty);
    Ok(())
}

/// Records left `ty` in the order they arrived (ids only go up).
pub(super) fn in_order(ty: &str, batches: &[RecordBatch]) -> Result<(), TestCaseError> {
    let ids = ids(batches);
    prop_assert!(ids.is_sorted_by(|a, b| a < b), "{}: order {:?}", ty, ids);
    Ok(())
}

/// Sources of the properties, read at compile time for the guard below.
const SOURCES: [&str; 5] = [
    include_str!("databases.rs"),
    include_str!("files.rs"),
    include_str!("lookups.rs"),
    include_str!("routing.rs"),
    include_str!("transforms.rs"),
];

/// Every built-in node is named (quoted) by some property, so a new node
/// can't land without one.
#[test]
fn every_node_has_a_property() {
    let missing: Vec<_> = Registry::builtin()
        .node_types()
        .filter(|t| {
            let quoted = format!("\"{t}\"");
            !SOURCES.iter().any(|s| s.contains(&quoted))
        })
        .collect();
    assert!(missing.is_empty(), "nodes without a property: {missing:?}");
}

/// Cutting keeps every row once, in order, makes empty batches for zero
/// sizes in the first pass and always ends.
#[test]
fn batches_cut_every_row_once() {
    let rows: Vec<Row> = (0..7).map(|i| (Some(i), None)).collect();
    let cut = batches(&rows, &[0, 3]);
    let sizes: Vec<_> = cut.iter().map(RecordBatch::num_rows).collect();
    assert_eq!(sizes, [0, 3, 4]);
    assert_eq!(ids(&cut), (0..7).collect::<Vec<_>>());
    assert_eq!(batches(&[], &[2, 0]).len(), 2);
    assert_eq!(count(&batches(&rows, &[0])), 7);
}
