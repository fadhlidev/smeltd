//! Tests of `sorted_merge`.

use std::sync::Arc;

use arrow_array::{Array, ArrayRef, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use serde_json::json;

use super::*;
use crate::nodes::sort::{Nulls, Order};
use crate::nodes::testing::config;
use crate::pipeline::{BATCH_ROWS, InfoInputs, Input, Output, Stats, run_detached_streams};

/// Builds from JSON.
fn build(v: serde_json::Value) -> Result<Box<dyn Node>, Diagnostic> {
    SortedMerge::build(config(v))
}

/// Batch with integer `id` and text `name` (`None` for null).
fn people(rows: &[(Option<i64>, Option<&str>)]) -> RecordBatch {
    let ids: ArrayRef = Arc::new(Int64Array::from(
        rows.iter().map(|r| r.0).collect::<Vec<_>>(),
    ));
    let names: ArrayRef = Arc::new(StringArray::from(
        rows.iter().map(|r| r.1).collect::<Vec<_>>(),
    ));
    RecordBatch::try_from_iter([("id", ids), ("name", names)]).expect("batch")
}

/// Runs `sorted_merge` over named streams.
async fn merged(
    cfg: serde_json::Value,
    streams: Vec<(&str, Vec<RecordBatch>)>,
) -> Result<Vec<RecordBatch>, Diagnostic> {
    let node = build(cfg)?;
    Ok(run_detached_streams(node, streams, &[]).await?.batches)
}

/// Each output record as `field=value` pairs joined by `,` (`-` for null).
fn rows(out: &[RecordBatch]) -> Vec<String> {
    let mut all = Vec::new();
    for b in out {
        let cols: Vec<(String, StringArray)> = b
            .schema()
            .fields()
            .iter()
            .zip(b.columns())
            .map(|(f, c)| {
                let c = arrow_cast::cast(c, &DataType::Utf8).expect("text");
                let c = c
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .expect("utf8")
                    .clone();
                (f.name().clone(), c)
            })
            .collect();
        for i in 0..b.num_rows() {
            let row: Vec<String> = cols
                .iter()
                .map(|(n, c)| format!("{n}={}", if c.is_valid(i) { c.value(i) } else { "-" }))
                .collect();
            all.push(row.join(","));
        }
    }
    all
}

/// Merges three sorted streams across batch boundaries and empty batches,
/// keeping duplicates and breaking ties in link order.
#[tokio::test]
async fn merges_three_sorted_streams() {
    let a = vec![
        people(&[(Some(1), Some("a1")), (Some(3), Some("a3"))]),
        people(&[]),
        people(&[(Some(3), Some("a3b")), (None, Some("a_nil"))]),
    ];
    let b = vec![
        people(&[(Some(2), Some("b2")), (Some(3), Some("b3"))]),
        people(&[(Some(5), Some("b5"))]),
    ];
    let c = vec![people(&[
        (Some(1), Some("c1")),
        (Some(4), Some("c4")),
        (None, Some("c_nil")),
    ])];
    let out = merged(
        json!({ "fields": [{ "name": "id" }] }),
        vec![("a", a), ("b", b), ("c", c)],
    )
    .await
    .expect("merges");
    assert_eq!(
        rows(&out),
        [
            "id=1,name=a1",
            "id=1,name=c1",
            "id=2,name=b2",
            "id=3,name=a3",
            "id=3,name=a3b",
            "id=3,name=b3",
            "id=4,name=c4",
            "id=5,name=b5",
            "id=-,name=a_nil",
            "id=-,name=c_nil",
        ]
    );
}

/// Merges five streams to exercise multi-level heap sift-down.
#[tokio::test]
async fn merges_five_streams() {
    let streams: Vec<(&str, Vec<RecordBatch>)> = ["s0", "s1", "s2", "s3", "s4"]
        .into_iter()
        .enumerate()
        .map(|(idx, name)| {
            let i = idx as i64;
            let b = people(&[
                (Some(i), Some(name)),
                (Some(i + 5), Some(name)),
                (Some(i + 10), Some(name)),
            ]);
            (name, vec![b])
        })
        .collect();
    let out = merged(json!({ "fields": [{ "name": "id" }] }), streams)
        .await
        .expect("merges");
    let got = rows(&out);
    assert_eq!(got.len(), 15);
    for (idx, line) in got.iter().enumerate() {
        let s = idx % 5;
        assert_eq!(line, &format!("id={idx},name=s{s}"));
    }
}

/// Supports descending order, nulls first, and composite keys.
#[tokio::test]
async fn descending_nulls_first_and_composite_keys() {
    let a = vec![people(&[
        (None, Some("z")),
        (Some(5), Some("a")),
        (Some(2), Some("b")),
    ])];
    let b = vec![people(&[
        (None, Some("a")),
        (Some(5), Some("b")),
        (Some(2), Some("a")),
        (Some(1), Some("c")),
    ])];
    let out = merged(
        json!({ "fields": [
            { "name": "id", "order": "descending", "nulls": "first" },
            { "name": "name", "order": "ascending" }
        ] }),
        vec![("a", a), ("b", b)],
    )
    .await
    .expect("merges");
    assert_eq!(
        rows(&out),
        [
            "id=-,name=a",
            "id=-,name=z",
            "id=5,name=a",
            "id=5,name=b",
            "id=2,name=a",
            "id=2,name=b",
            "id=1,name=c",
        ]
    );
}

/// Zero streams, all-empty streams, and schema-only empty batches.
#[tokio::test]
async fn empty_and_single_streams() {
    let cfg = || json!({ "fields": [{ "name": "id" }] });
    assert!(merged(cfg(), vec![]).await.expect("no streams").is_empty());
    assert!(
        merged(cfg(), vec![("a", vec![]), ("b", vec![])])
            .await
            .expect("no batches")
            .is_empty()
    );
    let schema_only = merged(
        cfg(),
        vec![("a", vec![people(&[])]), ("b", vec![people(&[])])],
    )
    .await
    .expect("empty batches");
    assert_eq!(schema_only.len(), 1);
    assert_eq!(schema_only[0].num_rows(), 0);
    assert_eq!(schema_only[0].schema().field(0).name(), "id");

    // Single stream passes through in order.
    let single = merged(
        cfg(),
        vec![(
            "only",
            vec![people(&[(Some(1), Some("x")), (Some(2), Some("y"))])],
        )],
    )
    .await
    .expect("single");
    assert_eq!(rows(&single), ["id=1,name=x", "id=2,name=y"]);

    // One empty stream, one populated stream.
    let half = merged(
        cfg(),
        vec![
            ("empty", vec![]),
            ("full", vec![people(&[(Some(7), Some("ok"))])]),
        ],
    )
    .await
    .expect("half");
    assert_eq!(rows(&half), ["id=7,name=ok"]);
}

/// Reordered columns and differing nullability across streams align cleanly.
#[tokio::test]
async fn aligns_column_order_and_nullability() {
    let non_null_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, false),
    ]));
    let a = RecordBatch::try_new(
        non_null_schema,
        vec![
            Arc::new(Int64Array::from(vec![1, 3])),
            Arc::new(StringArray::from(vec!["a1", "a3"])),
        ],
    )
    .expect("a");
    // Stream `b` has columns in reverse order and nullable with a null.
    let b = RecordBatch::try_from_iter([
        (
            "name",
            Arc::new(StringArray::from(vec![Some("b2"), None])) as ArrayRef,
        ),
        (
            "id",
            Arc::new(Int64Array::from(vec![Some(2), None])) as ArrayRef,
        ),
    ])
    .expect("b");
    let out = merged(
        json!({ "fields": [{ "name": "id" }] }),
        vec![("a", vec![a]), ("b", vec![b])],
    )
    .await
    .expect("merges");
    assert_eq!(
        rows(&out),
        [
            "id=1,name=a1",
            "id=2,name=b2",
            "id=3,name=a3",
            "id=-,name=-"
        ]
    );
}

/// Large inputs split outgoing batches at `BATCH_ROWS` (including the single-stream tail).
#[tokio::test]
async fn splits_large_outputs_at_batch_rows() {
    let make = |vals: Vec<i64>| {
        let ids: ArrayRef = Arc::new(Int64Array::from(vals));
        RecordBatch::try_from_iter([("id", ids)]).expect("batch")
    };
    let n = (BATCH_ROWS as i64) + 500;
    let evens: Vec<i64> = (0..n).map(|i| i * 2).collect();
    let odds: Vec<i64> = (0..n / 2).map(|i| i * 2 + 1).collect();
    let out = merged(
        json!({ "fields": [{ "name": "id" }] }),
        vec![("even", vec![make(evens)]), ("odd", vec![make(odds)])],
    )
    .await
    .expect("merges");
    let total: usize = out.iter().map(RecordBatch::num_rows).sum();
    assert_eq!(total, (n + n / 2) as usize);
    for b in &out {
        assert!(
            b.num_rows() <= BATCH_ROWS,
            "batch too big: {}",
            b.num_rows()
        );
    }
    // Check strictly non-decreasing output.
    let mut prev = i64::MIN;
    for b in &out {
        let col = b
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("i64");
        for v in col.values() {
            assert!(*v >= prev, "{v} < {prev}");
            prev = *v;
        }
    }
}

/// Out-of-order inputs fail, naming the offending stream and record, both
/// within a batch, across batches, and in the single-stream tail.
#[tokio::test]
async fn rejects_unsorted_inputs() {
    // Within a batch
    let e = merged(
        json!({ "fields": [{ "name": "id" }] }),
        vec![
            ("good", vec![people(&[(Some(1), None), (Some(2), None)])]),
            ("bad", vec![people(&[(Some(3), None), (Some(1), None)])]),
        ],
    )
    .await
    .expect_err("unsorted");
    assert!(e.summary.contains("\"bad\""), "{e:?}");
    assert!(e.summary.contains("record 2"), "{e:?}");

    // Across batch boundaries
    let e = merged(
        json!({ "fields": [{ "name": "id" }] }),
        vec![
            ("a", vec![people(&[(Some(1), None)])]),
            (
                "b",
                vec![people(&[(Some(5), None)]), people(&[(Some(4), None)])],
            ),
        ],
    )
    .await
    .expect_err("unsorted across batches");
    assert!(e.summary.contains("\"b\""), "{e:?}");
    assert!(e.summary.contains("record 1"), "{e:?}");

    // Descending order violated
    let e = merged(
        json!({ "fields": [{ "name": "id", "order": "descending" }] }),
        vec![("asc", vec![people(&[(Some(1), None), (Some(2), None)])])],
    )
    .await
    .expect_err("wrong direction");
    assert!(e.summary.contains("\"asc\""), "{e:?}");

    // Single-stream tail violated on second batch
    let e = merged(
        json!({ "fields": [{ "name": "id" }] }),
        vec![
            ("short", vec![people(&[(Some(1), None)])]),
            (
                "tail",
                vec![
                    people(&[(Some(2), None), (Some(5), None)]),
                    people(&[(Some(4), None)]),
                ],
            ),
        ],
    )
    .await
    .expect_err("tail unsorted");
    assert!(e.summary.contains("\"tail\""), "{e:?}");
}

/// Schema mismatches (missing field, extra field, different type, unknown key) fail clearly.
#[tokio::test]
async fn rejects_schema_mismatches() {
    let base = people(&[(Some(1), Some("a"))]);
    // Missing key field
    let e = merged(
        json!({ "fields": [{ "name": "nope" }] }),
        vec![("a", vec![base.clone()])],
    )
    .await
    .expect_err("missing key");
    assert_eq!(
        e.location.path,
        Some(KeyPath::root().key("fields").index(0).key("name"))
    );

    // Missing field on second stream
    let less =
        RecordBatch::try_from_iter([("id", Arc::new(Int64Array::from(vec![2])) as ArrayRef)])
            .expect("less");
    let e = merged(
        json!({ "fields": [{ "name": "id" }] }),
        vec![("a", vec![base.clone()]), ("b", vec![less])],
    )
    .await
    .expect_err("missing field");
    assert!(e.summary.contains("\"b\""), "{e:?}");
    assert!(e.summary.contains("\"name\""), "{e:?}");

    // Extra field on second stream
    let extra = RecordBatch::try_from_iter([
        ("id", Arc::new(Int64Array::from(vec![2])) as ArrayRef),
        ("name", Arc::new(StringArray::from(vec!["x"])) as ArrayRef),
        ("z", Arc::new(Int64Array::from(vec![9])) as ArrayRef),
    ])
    .expect("extra");
    let e = merged(
        json!({ "fields": [{ "name": "id" }] }),
        vec![("a", vec![base.clone()]), ("b", vec![extra])],
    )
    .await
    .expect_err("extra field");
    assert!(e.summary.contains("\"b\""), "{e:?}");
    assert!(e.summary.contains("\"z\""), "{e:?}");

    // Type mismatch on second stream
    let wrong_type = RecordBatch::try_from_iter([
        ("id", Arc::new(Int64Array::from(vec![2])) as ArrayRef),
        ("name", Arc::new(Int64Array::from(vec![99])) as ArrayRef),
    ])
    .expect("wrong_type");
    let e = merged(
        json!({ "fields": [{ "name": "id" }] }),
        vec![("a", vec![base]), ("b", vec![wrong_type])],
    )
    .await
    .expect_err("wrong type");
    assert!(e.summary.contains("\"name\""), "{e:?}");
    assert!(e.summary.contains("\"b\""), "{e:?}");
    assert!(e.summary.contains("\"a\""), "{e:?}");
}

/// Config checks: at least one key, non-blank, unique, unknown keys refused, defaults.
#[test]
fn checks_config() {
    for (cfg, at) in [
        (json!({ "fields": [] }), KeyPath::root().key("fields")),
        (
            json!({ "fields": [{ "name": " " }] }),
            KeyPath::root().key("fields").index(0).key("name"),
        ),
        (
            json!({ "fields": [{ "name": "id" }, { "name": "id" }] }),
            KeyPath::root().key("fields").index(1).key("name"),
        ),
    ] {
        let e = build(cfg).err().expect("refused");
        assert_eq!(e.location.path, Some(at), "{e:?}");
    }
    assert!(
        serde_json::from_value::<SortedMergeConfig>(
            json!({ "fields": [{ "name": "id" }], "nope": 1 })
        )
        .is_err()
    );
    let c: SortedMergeConfig = config(json!({ "fields": [{ "name": "id" }] }));
    assert_eq!(c.fields[0].order, Order::Ascending);
    assert_eq!(c.fields[0].nulls, Nulls::Last);
}

/// Wires the node with two bounded(1) streams and a bounded(1) output.
fn wired() -> (
    NodeIo,
    [async_channel::Sender<RecordBatch>; 2],
    async_channel::Receiver<RecordBatch>,
) {
    let stats = Arc::new(Stats::default());
    let (a, ar) = async_channel::bounded(1);
    let (b, br) = async_channel::bounded(1);
    let (tx, rx) = async_channel::bounded(1);
    let mut output = Output::new(smeltd_spec::Movement::Copy, stats.clone());
    output.connect(None, tx);
    let io = NodeIo {
        step: "merge".into(),
        input: Input::new(None, stats.clone()),
        streams: vec![
            ("a".into(), Input::new(Some(ar), stats.clone())),
            ("b".into(), Input::new(Some(br), stats.clone())),
        ],
        info: InfoInputs::new(Vec::new(), stats),
        output,
        result: Arc::default(),
        vars: Arc::default(),
        env: Arc::default(),
    };
    (io, [a, b], rx)
}

/// Stops cleanly without error once nobody downstream listens.
#[tokio::test]
async fn stops_when_output_closes() {
    let (io, [a, b], rx) = wired();
    drop(rx);
    let run = tokio::spawn(
        build(json!({ "fields": [{ "name": "id" }] }))
            .expect("build")
            .run(io),
    );
    let _ = a.send(people(&[(Some(1), None)])).await;
    let _ = b.send(people(&[(Some(2), None)])).await;
    drop((a, b));
    run.await.expect("joins").expect("stops cleanly");
}

/// Streams batch by batch with bounded(1) channels without buffering everything.
#[tokio::test]
async fn streams_batch_by_batch() {
    let (io, [a, b], rx) = wired();
    let run = tokio::spawn(
        build(json!({ "fields": [{ "name": "id" }] }))
            .expect("build")
            .run(io),
    );
    let feed = tokio::spawn(async move {
        for i in 0..20 {
            a.send(people(&[(Some(i * 2), Some("a"))]))
                .await
                .expect("a");
            b.send(people(&[(Some(i * 2 + 1), Some("b"))]))
                .await
                .expect("b");
        }
    });
    let mut got = Vec::new();
    while let Ok(b) = rx.recv().await {
        got.push(b);
    }
    feed.await.expect("feeds");
    run.await.expect("joins").expect("runs");
    let got = rows(&got);
    assert_eq!(got.len(), 40);
    assert_eq!(got[0], "id=0,name=a");
    assert_eq!(got[1], "id=1,name=b");
    assert_eq!(got[39], "id=39,name=b");
}
