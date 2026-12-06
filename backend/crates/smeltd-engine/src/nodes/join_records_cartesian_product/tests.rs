//! Tests of `join_records_cartesian_product`.

use std::sync::Arc;

use arrow_array::{Array, ArrayRef, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use async_channel::Sender;
use serde_json::json;

use super::*;
use crate::nodes::testing::config;
use crate::pipeline::{BATCH_ROWS, InfoInputs, Output, Stats, run_detached_info};

/// Builds from JSON.
fn build(v: serde_json::Value) -> Result<Box<dyn Node>, Diagnostic> {
    JoinRecordsCartesianProduct::build(config(v))
}

/// Batch of integer field `name` holding `values`.
fn ints(name: &str, values: &[i64]) -> RecordBatch {
    let c: ArrayRef = Arc::new(Int64Array::from(values.to_vec()));
    RecordBatch::try_from_iter([(name, c)]).expect("batch")
}

/// Batch of text field `name` holding `values` (`None` for null).
fn texts(name: &str, values: &[Option<&str>]) -> RecordBatch {
    let c: ArrayRef = Arc::new(StringArray::from(values.to_vec()));
    RecordBatch::try_from_iter([(name, c)]).expect("batch")
}

/// Runs the node with `main` on the main input and `other` on `other`.
async fn paired(
    cfg: serde_json::Value,
    main: Vec<RecordBatch>,
    other: Vec<RecordBatch>,
) -> Result<Vec<RecordBatch>, Diagnostic> {
    let node = build(cfg)?;
    Ok(
        run_detached_info(node, Some(main), vec![(OTHER, other)], &[])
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

/// Every main record meets every other record, main by main, in arrival
/// order across batches; nulls are copied as they are.
#[tokio::test]
async fn pairs_every_record() {
    let main = vec![ints("id", &[1, 2]), ints("id", &[3])];
    let other = vec![
        texts("size", &[Some("s"), None]),
        texts("size", &[]),
        texts("size", &[Some("l")]),
    ];
    let out = paired(json!({}), main, other).await.expect("pairs");
    assert_eq!(
        rows(&out),
        [
            "id=1,size=s",
            "id=1,size=-",
            "id=1,size=l",
            "id=2,size=s",
            "id=2,size=-",
            "id=2,size=l",
            "id=3,size=s",
            "id=3,size=-",
            "id=3,size=l",
        ]
    );
    let schema = out[0].schema();
    assert_eq!(schema.field(0).name(), "id");
    assert_eq!(schema.field(1).data_type(), &DataType::Utf8);
}

/// A field name on both sides fails with advice, and `other_prefix` keeps
/// them apart; a prefix still clashing fails too.
#[tokio::test]
async fn names_clash_or_get_prefixed() {
    let e = paired(json!({}), vec![ints("id", &[1])], vec![ints("id", &[2])])
        .await
        .expect_err("clash");
    assert!(e.summary.contains("\"id\""), "{e:?}");
    assert!(e.summary.contains("Set \"other_prefix\""), "{e:?}");
    assert_eq!(e.location.path, Some(KeyPath::root().key("other_prefix")));

    let out = paired(
        json!({ "other_prefix": "o_" }),
        vec![ints("id", &[1])],
        vec![ints("id", &[2])],
    )
    .await
    .expect("prefixed");
    assert_eq!(rows(&out), ["id=1,o_id=2"]);

    let main = RecordBatch::try_from_iter([
        ("id", Arc::new(Int64Array::from(vec![1])) as ArrayRef),
        ("o_id", Arc::new(Int64Array::from(vec![1])) as ArrayRef),
    ])
    .expect("batch");
    let e = paired(
        json!({ "other_prefix": "o_" }),
        vec![main],
        vec![ints("id", &[2])],
    )
    .await
    .expect_err("still clashes");
    assert!(e.summary.contains("Pick another"), "{e:?}");
}

/// An empty side pairs nothing. With both sides' fields known (empty
/// batches), one empty batch carries the joined fields; with no batch at
/// all on a side nothing is sent.
#[tokio::test]
async fn empty_sides_send_fields_only() {
    for (main, other) in [
        (vec![ints("id", &[])], vec![texts("size", &[Some("s")])]),
        (vec![ints("id", &[1, 2])], vec![texts("size", &[])]),
        (
            vec![ints("id", &[]), ints("id", &[])],
            vec![texts("size", &[])],
        ),
    ] {
        let out = paired(json!({}), main, other).await.expect("runs");
        assert_eq!(out.len(), 1, "one empty batch");
        assert_eq!(out[0].num_rows(), 0);
        let names: Vec<_> = out[0]
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect();
        assert_eq!(names, ["id", "size"]);
    }
    let out = paired(json!({}), vec![ints("id", &[1])], Vec::new())
        .await
        .expect("no other");
    assert!(out.is_empty());
    let out = paired(json!({}), Vec::new(), vec![texts("size", &[Some("s")])])
        .await
        .expect("no main");
    assert!(out.is_empty());
}

/// Many pairs are split into batches of at most `BATCH_ROWS`, in order.
#[tokio::test]
async fn big_products_are_split() {
    let n = i64::try_from(BATCH_ROWS).expect("fits") + 7;
    let main = vec![ints("m", &[0, 1, 2])];
    let other = vec![ints("o", &(0..n).collect::<Vec<_>>())];
    let out = paired(json!({}), main, other).await.expect("pairs");
    assert!(out.iter().all(|b| b.num_rows() <= BATCH_ROWS));
    let total: usize = out.iter().map(RecordBatch::num_rows).sum();
    assert_eq!(total, 3 * (BATCH_ROWS + 7));
    let all = arrow_select::concat::concat_batches(&out[0].schema(), &out).expect("concat");
    let m = all
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("m");
    let o = all
        .column(1)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("o");
    for k in 0..total {
        let n = usize::try_from(n).expect("fits");
        assert_eq!(m.value(k), i64::try_from(k / n).expect("fits"));
        assert_eq!(o.value(k), i64::try_from(k % n).expect("fits"));
    }
}

/// Main batches with new fields get a fresh plan; other batches differing
/// only in nullability are gathered, other ones changing fields fail.
#[tokio::test]
async fn fields_change() {
    let wide = RecordBatch::try_from_iter([
        ("id", Arc::new(Int64Array::from(vec![2])) as ArrayRef),
        ("x", Arc::new(Int64Array::from(vec![9])) as ArrayRef),
    ])
    .expect("batch");
    let strict = Arc::new(Schema::new(vec![Field::new("size", DataType::Utf8, false)]));
    let strict = RecordBatch::try_new(
        strict,
        vec![Arc::new(StringArray::from(vec!["m"])) as ArrayRef],
    )
    .expect("batch");
    let out = paired(
        json!({}),
        vec![ints("id", &[1]), wide],
        vec![texts("size", &[Some("s")]), strict],
    )
    .await
    .expect("pairs");
    assert_eq!(
        rows(&out),
        [
            "id=1,size=s",
            "id=1,size=m",
            "id=2,x=9,size=s",
            "id=2,x=9,size=m"
        ]
    );

    let e = paired(
        json!({}),
        vec![ints("id", &[1])],
        vec![texts("size", &[Some("s")]), ints("size", &[1])],
    )
    .await
    .expect_err("other changed");
    assert!(e.summary.contains("changed fields"), "{e:?}");
}

/// Config checks: empty prefix, zero memory, unknown keys.
#[test]
fn checks_config() {
    let e = build(json!({ "other_prefix": "" }))
        .err()
        .expect("empty prefix");
    assert_eq!(e.location.path, Some(KeyPath::root().key("other_prefix")));
    let e = build(json!({ "memory_mb": 0 })).err().expect("no memory");
    assert_eq!(e.location.path, Some(KeyPath::root().key("memory_mb")));
    assert!(serde_json::from_value::<CartesianConfig>(json!({ "nope": 1 })).is_err());
    let c: CartesianConfig = config(json!({}));
    assert_eq!(c.memory_mb, 256);
    assert!(c.other_prefix.is_none());
}

/// Wires the node with bounded links: senders for main and other, the
/// receiver of its output.
fn wired() -> (
    NodeIo,
    [Sender<RecordBatch>; 2],
    async_channel::Receiver<RecordBatch>,
) {
    let stats = Arc::new(Stats::default());
    let (m, mr) = async_channel::bounded(1);
    let (o, or) = async_channel::bounded(1);
    let (tx, rx) = async_channel::bounded(1);
    let mut output = Output::new(smeltd_spec::Movement::Copy, stats.clone());
    output.connect(None, tx);
    let io = NodeIo {
        step: "x".into(),
        input: Input::new(Some(mr), stats.clone()),
        streams: Vec::new(),
        info: InfoInputs::new(
            vec![(OTHER.into(), Input::new(Some(or), stats.clone()))],
            stats,
        ),
        output,
        result: Arc::default(),
        vars: Arc::default(),
        env: Arc::default(),
    };
    (io, [m, o], rx)
}

/// Main batches sent before the other stream ends are read meanwhile, so a
/// sender filling the main link first doesn't stall the node.
#[tokio::test]
async fn reads_main_while_holding_other() {
    let (io, [m, o], rx) = wired();
    let run = tokio::spawn(build(json!({})).expect("build").run(io));
    for i in 0..5 {
        m.send(ints("id", &[i])).await.expect("main read meanwhile");
    }
    o.send(texts("size", &[Some("s")])).await.expect("other");
    drop((m, o));
    let mut got = Vec::new();
    while let Ok(b) = rx.recv().await {
        got.push(b);
    }
    run.await.expect("joins").expect("runs");
    assert_eq!(rows(&got).len(), 5);
    assert_eq!(rows(&got)[4], "id=4,size=s");
}

/// Other records past the memory limit fail with advice.
#[tokio::test]
async fn other_past_memory_fails() {
    let big: Vec<i64> = (0..200_000).collect();
    let other = vec![ints("o", &big); 6];
    let e = paired(json!({ "memory_mb": 1 }), vec![ints("id", &[1])], other)
        .await
        .expect_err("too big");
    assert!(e.summary.contains("memory_mb"), "{e:?}");
}

/// Once nobody listens the node stops without error.
#[tokio::test]
async fn stops_when_output_closes() {
    let (io, [m, o], rx) = wired();
    drop(rx);
    let run = tokio::spawn(build(json!({})).expect("build").run(io));
    o.send(texts("size", &[Some("s")])).await.expect("other");
    drop(o);
    let _ = m.send(ints("id", &[1])).await;
    drop(m);
    run.await.expect("joins").expect("stops cleanly");
}
