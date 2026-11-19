//! Tests of the `group_by` and `memory_group_by` nodes.

use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, Float64Array, Int64Array, RecordBatch, StringArray, UInt64Array,
};
use arrow_schema::DataType;
use serde_json::json;

use super::*;
use crate::nodes::testing::{collect, config, io};

/// Batch with a text key `k`, an integer `n` and a text `s`.
fn batch(k: &[Option<&str>], n: &[Option<i64>], s: &[&str]) -> RecordBatch {
    let k: ArrayRef = Arc::new(StringArray::from(k.to_vec()));
    let n: ArrayRef = Arc::new(Int64Array::from(n.to_vec()));
    let s: ArrayRef = Arc::new(StringArray::from(s.to_vec()));
    RecordBatch::try_from_iter([("k", k), ("n", n), ("s", s)]).expect("batch")
}

/// Runs `group_by` (`sorted`) or `memory_group_by` with `cfg` over `input`.
async fn grouped(
    sorted: bool,
    cfg: serde_json::Value,
    input: Vec<RecordBatch>,
) -> Result<Vec<RecordBatch>, Diagnostic> {
    let node = if sorted {
        GroupBy::build(config(cfg))?
    } else {
        MemoryGroupBy::build(config(cfg))?
    };
    collect(node, input).await
}

/// Column `name` of every output batch, concatenated, each value as text
/// (`None` for nulls).
fn texts(out: &[RecordBatch], name: &str) -> Vec<Option<String>> {
    out.iter()
        .flat_map(|b| {
            let a = b.column_by_name(name).expect("field").clone();
            let a = arrow_cast::cast(&a, &DataType::Utf8).expect("as text");
            let a = a
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("utf8")
                .clone();
            (0..a.len()).map(move |i| a.is_valid(i).then(|| a.value(i).to_owned()))
        })
        .collect()
}

/// `texts` with every value present.
fn all(out: &[RecordBatch], name: &str) -> Vec<String> {
    texts(out, name)
        .into_iter()
        .map(|v| v.expect("value"))
        .collect()
}

/// Three groups over two batches, `b` split across them.
fn sample() -> Vec<RecordBatch> {
    vec![
        batch(
            &[Some("a"), Some("a"), Some("b")],
            &[Some(1), Some(2), Some(10)],
            &["x", "y", "p"],
        ),
        batch(
            &[Some("b"), None, None],
            &[None, Some(5), Some(7)],
            &["q", "m", "n"],
        ),
    ]
}

/// Every op over sorted input; one record per run, in input order.
#[tokio::test]
async fn sorted_input_aggregates_per_run() {
    let cfg = json!({
        "group": ["k"],
        "aggregates": [
            { "name": "total", "op": "sum", "field": "n" },
            { "name": "mean", "op": "average", "field": "n" },
            { "name": "lo", "op": "min", "field": "n" },
            { "name": "hi", "op": "max", "field": "s" },
            { "name": "first", "op": "first", "field": "n" },
            { "name": "last", "op": "last", "field": "s" },
            { "name": "values", "op": "count", "field": "n" },
            { "name": "rows", "op": "count_rows" },
            { "name": "kinds", "op": "count_distinct", "field": "s" },
            { "name": "joined", "op": "concat", "field": "s", "separator": "|" },
            { "name": "mid", "op": "median", "field": "n" },
            { "name": "spread", "op": "std_dev", "field": "n" },
        ]
    });
    let out = grouped(true, cfg, sample()).await.expect("runs");
    let fields: Vec<String> = out[0]
        .schema()
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect();
    assert_eq!(fields[0], "k");
    assert_eq!(
        fields.len(),
        13,
        "group field then aggregates only: {fields:?}"
    );
    assert_eq!(texts(&out, "k"), [Some("a".into()), Some("b".into()), None]);
    assert_eq!(all(&out, "total"), ["3", "10", "12"]);
    assert_eq!(all(&out, "mean"), ["1.5", "10.0", "6.0"]);
    assert_eq!(all(&out, "lo"), ["1", "10", "5"]);
    assert_eq!(all(&out, "hi"), ["y", "q", "n"]);
    assert_eq!(all(&out, "first"), ["1", "10", "5"]);
    assert_eq!(all(&out, "last"), ["y", "q", "n"]);
    assert_eq!(all(&out, "values"), ["2", "1", "2"]);
    assert_eq!(all(&out, "rows"), ["2", "2", "2"]);
    assert_eq!(all(&out, "kinds"), ["2", "2", "2"]);
    assert_eq!(all(&out, "joined"), ["x|y", "p|q", "m|n"]);
    assert_eq!(texts(&out, "spread")[1], None, "one value has no spread");
    assert_eq!(
        out[0].column_by_name("total").expect("t").data_type(),
        &DataType::Int64
    );
    assert_eq!(
        out[0].column_by_name("joined").expect("j").data_type(),
        &DataType::Utf8
    );
}

/// A key seen again after another one starts a new group in sorted mode;
/// in memory mode it joins the first.
#[tokio::test]
async fn sorted_restarts_memory_merges() {
    let input = || {
        vec![batch(
            &[Some("a"), Some("b"), Some("a")],
            &[Some(1), Some(2), Some(4)],
            &["x", "y", "z"],
        )]
    };
    let cfg =
        || json!({ "group": ["k"], "aggregates": [{ "name": "t", "op": "sum", "field": "n" }] });
    let out = grouped(true, cfg(), input()).await.expect("sorted");
    assert_eq!(all(&out, "k"), ["a", "b", "a"]);
    assert_eq!(all(&out, "t"), ["1", "2", "4"]);
    let out = grouped(false, cfg(), input()).await.expect("memory");
    let mut pairs: Vec<(String, String)> = all(&out, "k").into_iter().zip(all(&out, "t")).collect();
    pairs.sort();
    assert_eq!(pairs, [("a".into(), "5".into()), ("b".into(), "2".into())]);
}

/// Several group fields; memory mode keeps first/last/concat in arrival
/// order whatever the key order.
#[tokio::test]
async fn memory_groups_on_several_fields() {
    let input = vec![
        batch(
            &[Some("a"), Some("b"), Some("a")],
            &[Some(1), Some(1), Some(1)],
            &["1", "2", "3"],
        ),
        batch(&[Some("b"), Some("a")], &[Some(1), Some(2)], &["4", "5"]),
    ];
    let cfg = json!({
        "group": ["k", "n"],
        "aggregates": [
            { "name": "c", "op": "concat", "field": "s" },
            { "name": "f", "op": "first", "field": "s" },
            { "name": "l", "op": "last", "field": "s" },
        ]
    });
    let out = grouped(false, cfg, input).await.expect("memory");
    let mut rows: Vec<String> = texts(&out, "k")
        .into_iter()
        .zip(all(&out, "n"))
        .zip(all(&out, "c"))
        .zip(all(&out, "f").into_iter().zip(all(&out, "l")))
        .map(|(((k, n), c), (f, l))| format!("{}/{n}:{c}:{f}:{l}", k.expect("k")))
        .collect();
    rows.sort();
    assert_eq!(rows, ["a/1:1, 3:1:3", "a/2:5:5:5", "b/1:2, 4:2:4"]);
}

/// Without group fields everything is one group, in both modes; no
/// records at all sends nothing.
#[tokio::test]
async fn no_group_fields_is_one_group() {
    for sorted in [true, false] {
        let cfg = json!({ "aggregates": [{ "name": "rows", "op": "count_rows" }] });
        let out = grouped(sorted, cfg, sample()).await.expect("one group");
        assert_eq!(all(&out, "rows"), ["6"]);
        assert_eq!(out[0].num_columns(), 1);
        let cfg = json!({ "aggregates": [{ "name": "rows", "op": "count_rows" }] });
        let out = grouped(sorted, cfg, vec![]).await.expect("nothing");
        assert!(out.iter().all(|b| b.num_rows() == 0), "{out:?}");
    }
}

/// Numbers: whole sums that overflow fail instead of wrapping; real
/// numbers sum as reals.
#[tokio::test]
async fn sums_are_checked() {
    let big = batch(
        &[Some("a"), Some("a")],
        &[Some(i64::MAX), Some(1)],
        &["x", "y"],
    );
    let cfg = json!({ "group": ["k"], "aggregates": [{ "name": "t", "op": "sum", "field": "n" }] });
    let e = grouped(false, cfg, vec![big]).await.expect_err("overflow");
    assert_eq!(e.summary, "The grouping failed.");
    let f: ArrayRef = Arc::new(Float64Array::from(vec![0.5, 0.25]));
    let b = RecordBatch::try_from_iter([("f", f)]).expect("batch");
    let cfg = json!({ "aggregates": [{ "name": "t", "op": "sum", "field": "f" }] });
    let out = grouped(true, cfg, vec![b]).await.expect("reals");
    assert_eq!(all(&out, "t"), ["0.75"]);
}

/// Groups split over many batches come out whole, with the run number
/// carried across batch borders.
#[tokio::test]
async fn runs_span_batches() {
    let input: Vec<RecordBatch> = (0..20)
        .map(|i| {
            let k = if i < 15 { "a" } else { "b" };
            batch(&[Some(k); 3], &[Some(1); 3], &["x"; 3])
        })
        .collect();
    let cfg = json!({ "group": ["k"], "aggregates": [{ "name": "t", "op": "sum", "field": "n" }] });
    let out = grouped(true, cfg, input).await.expect("runs");
    assert_eq!(all(&out, "k"), ["a", "b"]);
    assert_eq!(all(&out, "t"), ["45", "15"]);
}

/// The run numbers: same key same number, across batches; a key type
/// change starts a new run.
#[test]
fn numbers_runs() {
    let mut runs = run::Runs::new(&["k".to_owned()]);
    let n = |a: ArrayRef| -> Vec<u64> {
        a.as_any()
            .downcast_ref::<UInt64Array>()
            .expect("u64")
            .values()
            .to_vec()
    };
    let b1 = batch(
        &[Some("a"), Some("a"), Some("b")],
        &[None; 3],
        &["", "", ""],
    );
    assert_eq!(n(runs.number(&b1).expect("1")), [0, 0, 1]);
    let b2 = batch(&[Some("b"), None, None], &[None; 3], &["", "", ""]);
    assert_eq!(n(runs.number(&b2).expect("2")), [1, 2, 2]);
    let k: ArrayRef = Arc::new(Int64Array::from(vec![7, 7]));
    let b3 = RecordBatch::try_from_iter([("k", k)]).expect("batch");
    assert_eq!(n(runs.number(&b3).expect("3")), [3, 3]);
}

/// Fields are checked against the first records, with suggestions;
/// number ops refuse text.
#[tokio::test]
async fn field_errors() {
    let cfg = json!({ "group": ["kk"], "aggregates": [{ "name": "r", "op": "count_rows" }] });
    let e = grouped(true, cfg, sample()).await.expect_err("group");
    assert_eq!(
        e.location.path.map(|p| p.to_string()).as_deref(),
        Some("group[0]")
    );
    let cfg = json!({ "aggregates": [{ "name": "t", "op": "sum", "field": "nn" }] });
    let e = grouped(false, cfg, sample()).await.expect_err("field");
    assert_eq!(
        e.location.path.map(|p| p.to_string()).as_deref(),
        Some("aggregates[0].field")
    );
    let cfg = json!({ "aggregates": [{ "name": "t", "op": "average", "field": "s" }] });
    let e = grouped(false, cfg, sample()).await.expect_err("text");
    assert!(e.summary.contains("needs a number field"), "{}", e.summary);
}

/// Records that change fields midway stop the grouping with that reason.
#[tokio::test]
async fn changed_fields_fail() {
    let other: ArrayRef = Arc::new(Int64Array::from(vec![1]));
    let other = RecordBatch::try_from_iter([("z", other)]).expect("batch");
    let mut input = sample();
    input.push(other);
    let cfg = json!({ "group": ["k"], "aggregates": [{ "name": "r", "op": "count_rows" }] });
    let e = grouped(true, cfg, input).await.expect_err("changed");
    assert!(e.summary.contains("changed fields"), "{}", e.summary);
}

/// Config mistakes are caught at build time, at their path.
#[test]
fn config_errors() {
    let path = |cfg: serde_json::Value| {
        GroupBy::build(config(cfg))
            .err()
            .expect("bad config")
            .location
            .path
            .map(|p| p.to_string())
    };
    let agg = |a: serde_json::Value| json!({ "group": ["k"], "aggregates": [a] });
    assert_eq!(
        path(json!({ "aggregates": [] })).as_deref(),
        Some("aggregates")
    );
    assert_eq!(
        path(json!({ "group": ["k", "k"], "aggregates": [{ "name": "r", "op": "count_rows" }] }))
            .as_deref(),
        Some("group[1]")
    );
    assert_eq!(
        path(agg(json!({ "name": "k", "op": "count_rows" }))).as_deref(),
        Some("aggregates[0].name")
    );
    assert_eq!(
        path(agg(json!({ "name": " ", "op": "count_rows" }))).as_deref(),
        Some("aggregates[0].name")
    );
    assert_eq!(
        path(agg(
            json!({ "name": "r", "op": "count_rows", "field": "n" })
        ))
        .as_deref(),
        Some("aggregates[0].field")
    );
    assert_eq!(
        path(agg(json!({ "name": "r", "op": "sum" }))).as_deref(),
        Some("aggregates[0].field")
    );
    assert_eq!(
        path(agg(
            json!({ "name": "r", "op": "sum", "field": "n", "separator": "," })
        ))
        .as_deref(),
        Some("aggregates[0].separator")
    );
    assert_eq!(
        path(json!({ "aggregates": [{ "name": "r", "op": "count_rows" }], "memory_mb": 0 }))
            .as_deref(),
        Some("memory_mb")
    );
    let ok = MemoryGroupBy::build(config(
        json!({ "aggregates": [{ "name": "r", "op": "count_rows" }] }),
    ));
    assert!(ok.is_ok());
}

/// Every op has its YAML name, and only the numeric ones need numbers.
#[test]
fn op_names() {
    let ops = [
        (Op::Sum, "sum"),
        (Op::Average, "average"),
        (Op::Median, "median"),
        (Op::StdDev, "std_dev"),
        (Op::Min, "min"),
        (Op::Max, "max"),
        (Op::First, "first"),
        (Op::Last, "last"),
        (Op::Count, "count"),
        (Op::CountDistinct, "count_distinct"),
        (Op::CountRows, "count_rows"),
        (Op::Concat, "concat"),
    ];
    for (op, name) in ops {
        assert_eq!(run::op_name(op), name);
        let parsed: Op = serde_json::from_value(json!(name)).expect("op");
        assert_eq!(parsed, op);
    }
}

/// Sorted mode sends a group as soon as the next one starts, while the
/// input is still open: memory doesn't grow with the input.
#[tokio::test]
async fn sorted_sends_groups_early() {
    let cfg = json!({ "group": ["k"], "aggregates": [{ "name": "t", "op": "sum", "field": "n" }] });
    let node = GroupBy::build(config(cfg)).expect("node");
    let (tx, rx) = async_channel::bounded(4);
    let (nio, out) = io(Some(rx));
    let task = tokio::spawn(node.run(nio));
    tx.send(batch(
        &[Some("a"), Some("a")],
        &[Some(1), Some(2)],
        &["x", "y"],
    ))
    .await
    .expect("send");
    tx.send(batch(&[Some("b")], &[Some(5)], &["z"]))
        .await
        .expect("send");
    let early = tokio::time::timeout(std::time::Duration::from_secs(10), out.recv())
        .await
        .expect("group a before the input ends")
        .expect("batch");
    assert_eq!(all(&[early], "t"), ["3"]);
    drop(tx);
    task.await.expect("join").expect("runs");
    let rest: Vec<RecordBatch> = std::iter::from_fn(|| out.try_recv().ok()).collect();
    assert_eq!(all(&rest, "t"), ["5"]);
}
