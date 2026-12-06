//! Tests of `merge_records_diff`.

use std::sync::Arc;

use arrow_array::{Array, ArrayRef, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use serde_json::json;

use super::*;
use crate::nodes::testing::config;
use crate::pipeline::{BATCH_ROWS, InfoInputs, Input, Output, Stats, run_detached_info};

/// Builds from JSON.
fn build(v: serde_json::Value) -> Result<Box<dyn Node>, Diagnostic> {
    MergeRecordsDiff::build(config(v))
}

/// Batch with key `id` and text `name` (`None` for null).
fn people(rows: &[(Option<i64>, Option<&str>)]) -> RecordBatch {
    let ids: ArrayRef = Arc::new(Int64Array::from(
        rows.iter().map(|r| r.0).collect::<Vec<_>>(),
    ));
    let names: ArrayRef = Arc::new(StringArray::from(
        rows.iter().map(|r| r.1).collect::<Vec<_>>(),
    ));
    RecordBatch::try_from_iter([("id", ids), ("name", names)]).expect("batch")
}

/// Runs the node with `main` on the main input and `reference` on
/// `reference`.
async fn diffed(
    cfg: serde_json::Value,
    main: Vec<RecordBatch>,
    reference: Vec<RecordBatch>,
) -> Result<Vec<RecordBatch>, Diagnostic> {
    let node = build(cfg)?;
    Ok(
        run_detached_info(node, Some(main), vec![(REFERENCE, reference)], &[])
            .await?
            .batches,
    )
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

/// Every flag, in key order across batch boundaries; changed records carry
/// the main values, deleted ones the reference values; null keys match.
#[tokio::test]
async fn flags_every_record() {
    let main = vec![
        people(&[(Some(1), Some("ann")), (Some(2), Some("BOB"))]),
        people(&[]),
        people(&[(Some(4), Some("dan")), (Some(5), None), (None, Some("nil"))]),
    ];
    let reference = vec![
        people(&[(Some(1), Some("ann"))]),
        people(&[(Some(2), Some("bob")), (Some(3), Some("cy"))]),
        people(&[(Some(5), None), (Some(6), Some("eve")), (None, Some("nil"))]),
    ];
    let out = diffed(json!({ "keys": ["id"] }), main, reference)
        .await
        .expect("diffs");
    assert_eq!(
        rows(&out),
        [
            "id=1,name=ann,flag=identical",
            "id=2,name=BOB,flag=changed",
            "id=3,name=cy,flag=deleted",
            "id=4,name=dan,flag=new",
            "id=5,name=-,flag=identical",
            "id=6,name=eve,flag=deleted",
            "id=-,name=nil,flag=identical",
        ]
    );
    let schema = out[0].schema();
    assert_eq!(schema.field(2).name(), "flag");
    assert!(!schema.field(2).is_nullable());
    assert!(schema.field(0).is_nullable());
}

/// `values` limits the compared fields; with only keys nothing is compared
/// and every match is identical; `flag_field` renames the flag.
#[tokio::test]
async fn values_and_flag_field() {
    let wide = |id: i64, a: &str, b: &str| {
        RecordBatch::try_from_iter([
            ("id", Arc::new(Int64Array::from(vec![id])) as ArrayRef),
            ("a", Arc::new(StringArray::from(vec![a])) as ArrayRef),
            ("b", Arc::new(StringArray::from(vec![b])) as ArrayRef),
        ])
        .expect("batch")
    };
    let out = diffed(
        json!({ "keys": ["id"], "values": ["a"], "flag_field": "status" }),
        vec![wide(1, "x", "changed")],
        vec![wide(1, "x", "old")],
    )
    .await
    .expect("diffs");
    assert_eq!(rows(&out), ["id=1,a=x,b=changed,status=identical"]);

    let out = diffed(
        json!({ "keys": ["id"], "values": ["b"] }),
        vec![wide(1, "x", "changed")],
        vec![wide(1, "x", "old")],
    )
    .await
    .expect("diffs");
    assert_eq!(rows(&out), ["id=1,a=x,b=changed,flag=changed"]);

    let only = |v: &[i64]| {
        RecordBatch::try_from_iter([("id", Arc::new(Int64Array::from(v.to_vec())) as ArrayRef)])
            .expect("batch")
    };
    let out = diffed(
        json!({ "keys": ["id"] }),
        vec![only(&[1, 2])],
        vec![only(&[2])],
    )
    .await
    .expect("diffs");
    assert_eq!(rows(&out), ["id=1,flag=new", "id=2,flag=identical"]);
}

/// Fields may sit in another order on the reference input; nullability may
/// differ too.
#[tokio::test]
async fn reference_fields_line_up() {
    let strict = Arc::new(Schema::new(vec![
        Field::new("name", DataType::Utf8, false),
        Field::new("id", DataType::Int64, false),
    ]));
    let reference = RecordBatch::try_new(
        strict,
        vec![
            Arc::new(StringArray::from(vec!["ann", "zed"])) as ArrayRef,
            Arc::new(Int64Array::from(vec![1, 9])) as ArrayRef,
        ],
    )
    .expect("batch");
    let out = diffed(
        json!({ "keys": ["id"] }),
        vec![people(&[(Some(1), Some("ann"))])],
        vec![reference],
    )
    .await
    .expect("diffs");
    assert_eq!(
        rows(&out),
        ["id=1,name=ann,flag=identical", "id=9,name=zed,flag=deleted"]
    );
}

/// One side empty or missing: every record of the other side is new or
/// deleted; empty batches only still send the fields; nothing at all sends
/// nothing.
#[tokio::test]
async fn empty_sides() {
    let out = diffed(
        json!({ "keys": ["id"] }),
        vec![people(&[(Some(1), Some("a"))])],
        Vec::new(),
    )
    .await
    .expect("diffs");
    assert_eq!(rows(&out), ["id=1,name=a,flag=new"]);

    let out = diffed(
        json!({ "keys": ["id"] }),
        Vec::new(),
        vec![people(&[]), people(&[(Some(1), Some("a"))])],
    )
    .await
    .expect("diffs");
    assert_eq!(rows(&out), ["id=1,name=a,flag=deleted"]);

    let out = diffed(
        json!({ "keys": ["id"] }),
        vec![people(&[])],
        vec![people(&[])],
    )
    .await
    .expect("diffs");
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].num_rows(), 0);
    assert_eq!(out[0].num_columns(), 3);

    let out = diffed(json!({ "keys": ["id"] }), Vec::new(), Vec::new())
        .await
        .expect("diffs");
    assert!(out.is_empty());
}

/// Many records go out in batches of at most `BATCH_ROWS`, none lost.
#[tokio::test]
async fn big_inputs_are_split() {
    let n = i64::try_from(BATCH_ROWS).expect("fits") * 2 + 5;
    let even: Vec<(Option<i64>, Option<&str>)> = (0..n)
        .filter(|i| i % 2 == 0)
        .map(|i| (Some(i), Some("x")))
        .collect();
    let all: Vec<(Option<i64>, Option<&str>)> = (0..n).map(|i| (Some(i), Some("x"))).collect();
    let out = diffed(
        json!({ "keys": ["id"] }),
        vec![people(&all)],
        vec![people(&even)],
    )
    .await
    .expect("diffs");
    assert!(out.iter().all(|b| b.num_rows() <= BATCH_ROWS));
    let got = rows(&out);
    assert_eq!(got.len(), usize::try_from(n).expect("fits"));
    assert_eq!(got[0], "id=0,name=x,flag=identical");
    assert_eq!(got[1], "id=1,name=x,flag=new");
}

/// Out of order, a repeated key (within a batch or across batches) fails
/// on either side, naming it.
#[tokio::test]
async fn order_and_duplicates_fail() {
    let cases = [
        (
            vec![people(&[(Some(2), None), (Some(1), None)])],
            vec![],
            "main",
            "not sorted",
        ),
        (
            vec![people(&[(Some(1), None)]), people(&[(Some(1), None)])],
            vec![],
            "main",
            "same key",
        ),
        (
            vec![],
            vec![people(&[(None, None), (Some(1), None)])],
            "reference",
            "not sorted",
        ),
        (
            vec![],
            vec![people(&[(None, None), (None, None)])],
            "reference",
            "same key",
        ),
    ];
    for (main, reference, side, what) in cases {
        let e = diffed(json!({ "keys": ["id"] }), main, reference)
            .await
            .expect_err("fails");
        assert!(e.summary.contains(side), "{e:?}");
        assert!(e.summary.contains(what), "{e:?}");
    }
}

/// Different fields across inputs or batches fail; unknown keys or values
/// and a clashing flag field fail at their config path.
#[tokio::test]
async fn field_problems_fail() {
    let ids = RecordBatch::try_from_iter([("id", Arc::new(Int64Array::from(vec![1])) as ArrayRef)])
        .expect("batch");
    let e = diffed(
        json!({ "keys": ["id"] }),
        vec![people(&[(Some(1), None)])],
        vec![ids.clone()],
    )
    .await
    .expect_err("missing field");
    assert!(
        e.summary.contains("reference input has no field \"name\""),
        "{e:?}"
    );

    let e = diffed(
        json!({ "keys": ["id"] }),
        vec![ids],
        vec![people(&[(Some(1), None)])],
    )
    .await
    .expect_err("extra field");
    assert!(
        e.summary.contains("\"name\" the first records lack"),
        "{e:?}"
    );

    let texts = RecordBatch::try_from_iter([
        ("id", Arc::new(StringArray::from(vec!["1"])) as ArrayRef),
        ("name", Arc::new(StringArray::from(vec!["a"])) as ArrayRef),
    ])
    .expect("batch");
    let e = diffed(
        json!({ "keys": ["id"] }),
        vec![people(&[(Some(1), None)])],
        vec![texts],
    )
    .await
    .expect_err("type");
    assert!(e.summary.contains("\"id\" is Utf8"), "{e:?}");

    for (cfg, at) in [
        (
            json!({ "keys": ["nope"] }),
            KeyPath::root().key("keys").index(0),
        ),
        (
            json!({ "keys": ["id"], "values": ["nope"] }),
            KeyPath::root().key("values").index(0),
        ),
        (
            json!({ "keys": ["id"], "flag_field": "name" }),
            KeyPath::root().key("flag_field"),
        ),
    ] {
        let e = diffed(cfg, vec![people(&[(Some(1), None)])], Vec::new())
            .await
            .expect_err("bad field");
        assert_eq!(e.location.path, Some(at), "{e:?}");
    }
}

/// Config checks: keys needed and unique, values not keys, flag named,
/// unknown keys refused, defaults.
#[test]
fn checks_config() {
    for (cfg, at) in [
        (json!({ "keys": [] }), KeyPath::root().key("keys")),
        (
            json!({ "keys": ["id", "id"] }),
            KeyPath::root().key("keys").index(1),
        ),
        (
            json!({ "keys": ["id"], "values": [] }),
            KeyPath::root().key("values"),
        ),
        (
            json!({ "keys": ["id"], "values": ["a", "id"] }),
            KeyPath::root().key("values").index(1),
        ),
        (
            json!({ "keys": ["id"], "flag_field": " " }),
            KeyPath::root().key("flag_field"),
        ),
    ] {
        let e = build(cfg).err().expect("refused");
        assert_eq!(e.location.path, Some(at), "{e:?}");
    }
    assert!(
        serde_json::from_value::<MergeDiffConfig>(json!({ "keys": ["id"], "nope": 1 })).is_err()
    );
    let c: MergeDiffConfig = config(json!({ "keys": ["id"] }));
    assert_eq!(c.flag_field, "flag");
    assert!(c.values.is_none());
}

/// Wires the node with bounded links: senders for main and reference, the
/// receiver of its output.
fn wired() -> (
    NodeIo,
    [async_channel::Sender<RecordBatch>; 2],
    async_channel::Receiver<RecordBatch>,
) {
    let stats = Arc::new(Stats::default());
    let (m, mr) = async_channel::bounded(1);
    let (r, rr) = async_channel::bounded(1);
    let (tx, rx) = async_channel::bounded(1);
    let mut output = Output::new(smeltd_spec::Movement::Copy, stats.clone());
    output.connect(None, tx);
    let io = NodeIo {
        step: "x".into(),
        input: Input::new(Some(mr), stats.clone()),
        streams: Vec::new(),
        info: InfoInputs::new(
            vec![(REFERENCE.into(), Input::new(Some(rr), stats.clone()))],
            stats,
        ),
        output,
        result: Arc::default(),
        vars: Arc::default(),
        env: Arc::default(),
    };
    (io, [m, r], rx)
}

/// Once nobody listens the node stops without error.
#[tokio::test]
async fn stops_when_output_closes() {
    let (io, [m, r], rx) = wired();
    drop(rx);
    let run = tokio::spawn(build(json!({ "keys": ["id"] })).expect("build").run(io));
    let _ = m.send(people(&[(Some(1), None)])).await;
    let _ = r.send(people(&[(Some(2), None)])).await;
    drop((m, r));
    run.await.expect("joins").expect("stops cleanly");
}

/// Streams through: with one-batch links, many batches per side pass
/// without the node holding them all.
#[tokio::test]
async fn streams_batch_by_batch() {
    let (io, [m, r], rx) = wired();
    let run = tokio::spawn(build(json!({ "keys": ["id"] })).expect("build").run(io));
    let feed = tokio::spawn(async move {
        for i in 0..20 {
            m.send(people(&[(Some(i * 2), Some("x"))]))
                .await
                .expect("main");
            r.send(people(&[(Some(i * 2 + 1), Some("y"))]))
                .await
                .expect("reference");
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
    assert_eq!(got[0], "id=0,name=x,flag=new");
    assert_eq!(got[39], "id=39,name=y,flag=deleted");
}
