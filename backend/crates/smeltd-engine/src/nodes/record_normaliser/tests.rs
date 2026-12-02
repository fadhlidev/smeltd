//! Tests of `record_normaliser`.

use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, Decimal128Array, Int32Array, Int64Array, LargeStringArray, RecordBatch,
    StringArray,
};
use arrow_schema::DataType;
use serde_json::json;
use smeltd_core::Diagnostic;

use super::*;
use crate::nodes::testing::{collect, config, io, replans};

/// Builds from JSON.
fn build(v: serde_json::Value) -> Result<Box<dyn Node>, Diagnostic> {
    RecordNormaliser::build(config(v))
}

/// Batch of named columns.
fn batch(cols: Vec<(&str, ArrayRef)>) -> RecordBatch {
    RecordBatch::try_from_iter(cols).expect("batch")
}

/// Two shops with sales and cost for two quarters; shop `b` has no q2.
fn shops() -> RecordBatch {
    batch(vec![
        ("shop", Arc::new(StringArray::from(vec!["a", "b"]))),
        (
            "q1_sales",
            Arc::new(Int64Array::from(vec![Some(10), Some(30)])),
        ),
        (
            "q1_cost",
            Arc::new(Int64Array::from(vec![Some(1), Some(3)])),
        ),
        ("q2_sales", Arc::new(Int64Array::from(vec![Some(20), None]))),
        ("q2_cost", Arc::new(Int64Array::from(vec![Some(2), None]))),
    ])
}

/// Quarter config over [`shops`].
fn quarters(skip_empty: bool) -> serde_json::Value {
    json!({
        "type_field": "quarter",
        "skip_empty": skip_empty,
        "groups": [
            { "value": "q1", "fields": [
                { "source": "q1_sales", "target": "sales" },
                { "source": "q1_cost", "target": "cost" },
            ]},
            { "value": "q2", "fields": [
                { "source": "q2_sales", "target": "sales" },
                { "source": "q2_cost", "target": "cost" },
            ]},
        ]
    })
}

/// Column `name` of every output batch, each value as text.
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

/// `Some` of each text, `None` for `"-"`.
fn want(v: &[&str]) -> Vec<Option<String>> {
    v.iter()
        .map(|s| (*s != "-").then(|| (*s).to_owned()))
        .collect()
}

/// Field names of the first output batch.
fn names(out: &[RecordBatch]) -> Vec<String> {
    out[0]
        .schema()
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect()
}

/// The error a config gives when built.
fn build_err(v: serde_json::Value) -> Diagnostic {
    build(v.clone())
        .err()
        .unwrap_or_else(|| panic!("{v} builds"))
}

/// The error a config gives when run on `input`.
async fn run_err(v: serde_json::Value, input: RecordBatch) -> Diagnostic {
    collect(build(v).expect("builds"), vec![input])
        .await
        .expect_err("fails")
}

/// One record per group and record, record by record, sources dropped.
#[tokio::test]
async fn one_record_per_group() {
    let out = collect(build(quarters(false)).expect("builds"), vec![shops()])
        .await
        .expect("runs");
    assert_eq!(names(&out), ["shop", "quarter", "sales", "cost"]);
    assert_eq!(texts(&out, "shop"), want(&["a", "a", "b", "b"]));
    assert_eq!(texts(&out, "quarter"), want(&["q1", "q2", "q1", "q2"]));
    assert_eq!(texts(&out, "sales"), want(&["10", "20", "30", "-"]));
    assert_eq!(texts(&out, "cost"), want(&["1", "2", "3", "-"]));
    let schema = out[0].schema();
    assert_eq!(schema.field(1).data_type(), &DataType::Utf8);
    assert!(!schema.field(1).is_nullable());
    assert_eq!(schema.field(2).data_type(), &DataType::Int64);
}

/// `skip_empty` leaves out groups whose sources are all null, not ones
/// with some value.
#[tokio::test]
async fn skip_empty_leaves_out_empty_groups() {
    let mut input = shops();
    let cost: ArrayRef = Arc::new(Int64Array::from(vec![Some(2), Some(4)]));
    input = batch(vec![
        ("shop", input.column(0).clone()),
        ("q1_sales", input.column(1).clone()),
        ("q1_cost", input.column(2).clone()),
        ("q2_sales", input.column(3).clone()),
        ("q2_cost", input.column(4).clone()),
        ("extra", cost),
    ]);
    let out = collect(build(quarters(true)).expect("builds"), vec![shops(), input])
        .await
        .expect("runs");
    assert_eq!(texts(&out[..1], "quarter"), want(&["q1", "q2", "q1"]));
    assert_eq!(texts(&out[..1], "shop"), want(&["a", "a", "b"]));
    assert_eq!(texts(&out[1..], "extra"), want(&["2", "2", "4"]));
}

/// A target some group doesn't fill is null in that group's records.
#[tokio::test]
async fn unfilled_targets_are_null() {
    let cfg = json!({
        "type_field": "kind",
        "groups": [
            { "value": "home", "fields": [
                { "source": "home_phone", "target": "phone" },
                { "source": "home_fax", "target": "fax" },
            ]},
            { "value": "work", "fields": [{ "source": "work_phone", "target": "phone" }] },
        ]
    });
    let input = batch(vec![
        ("home_phone", Arc::new(StringArray::from(vec!["1"]))),
        ("home_fax", Arc::new(StringArray::from(vec!["2"]))),
        ("work_phone", Arc::new(StringArray::from(vec!["3"]))),
    ]);
    let parsed: NormaliserConfig = config(cfg.clone());
    assert_eq!(unfilled(&parsed), [("fax", vec!["work"])]);
    let out = collect(build(cfg).expect("builds"), vec![input])
        .await
        .expect("runs");
    assert_eq!(names(&out), ["kind", "phone", "fax"]);
    assert_eq!(texts(&out, "phone"), want(&["1", "3"]));
    assert_eq!(texts(&out, "fax"), want(&["2", "-"]));
    assert!(unfilled(&config(quarters(false))).is_empty());
}

/// Sources of one target widen to a type holding all their values.
#[tokio::test]
async fn sources_widen_losslessly() {
    let cfg = json!({
        "type_field": "g",
        "groups": [
            { "value": "a", "fields": [
                { "source": "i32", "target": "i" },
                { "source": "d1", "target": "d" },
                { "source": "s", "target": "s" },
            ]},
            { "value": "b", "fields": [
                { "source": "i64", "target": "i" },
                { "source": "d2", "target": "d" },
                { "source": "ls", "target": "s" },
            ]},
        ]
    });
    let d1 = Decimal128Array::from(vec![125])
        .with_precision_and_scale(5, 2)
        .expect("decimal");
    let d2 = Decimal128Array::from(vec![12_345])
        .with_precision_and_scale(10, 3)
        .expect("decimal");
    let input = batch(vec![
        ("i32", Arc::new(Int32Array::from(vec![7]))),
        ("i64", Arc::new(Int64Array::from(vec![i64::MAX]))),
        ("d1", Arc::new(d1)),
        ("d2", Arc::new(d2)),
        ("s", Arc::new(StringArray::from(vec!["x"]))),
        ("ls", Arc::new(LargeStringArray::from(vec!["y"]))),
    ]);
    let out = collect(build(cfg).expect("builds"), vec![input])
        .await
        .expect("runs");
    let schema = out[0].schema();
    assert_eq!(schema.field(1).data_type(), &DataType::Int64);
    assert_eq!(schema.field(2).data_type(), &DataType::Decimal128(10, 3));
    assert_eq!(schema.field(3).data_type(), &DataType::LargeUtf8);
    assert_eq!(texts(&out, "i"), want(&["7", &i64::MAX.to_string()]));
    assert_eq!(texts(&out, "d"), want(&["1.250", "12.345"]));
    assert_eq!(texts(&out, "s"), want(&["x", "y"]));
}

/// Mixing types that would lose values fails at the second source.
#[tokio::test]
async fn lossy_mixes_fail() {
    let cfg = json!({
        "type_field": "g",
        "groups": [
            { "value": "a", "fields": [{ "source": "x", "target": "t" }] },
            { "value": "b", "fields": [{ "source": "y", "target": "t" }] },
        ]
    });
    let pairs: [(ArrayRef, ArrayRef); 3] = [
        (
            Arc::new(Int64Array::from(vec![1])),
            Arc::new(arrow_array::Float64Array::from(vec![1.5])),
        ),
        (
            Arc::new(arrow_array::Date32Array::from(vec![1])),
            Arc::new(arrow_array::TimestampMicrosecondArray::from(vec![1]).with_timezone("+00:00")),
        ),
        (
            Arc::new(StringArray::from(vec!["1"])),
            Arc::new(Int64Array::from(vec![1])),
        ),
    ];
    for (x, y) in pairs {
        let err = run_err(cfg.clone(), batch(vec![("x", x), ("y", y)])).await;
        assert_eq!(
            err.location.path,
            Some(
                KeyPath::root()
                    .key("groups")
                    .index(1)
                    .key("fields")
                    .index(0)
                    .key("source")
            ),
            "{}",
            err.summary
        );
        assert!(err.summary.contains("\"y\""), "{}", err.summary);
    }
}

/// Text and `json` text don't share a target.
#[tokio::test]
async fn text_and_json_dont_mix() {
    let cfg = json!({
        "type_field": "g",
        "groups": [
            { "value": "a", "fields": [{ "source": "x", "target": "t" }] },
            { "value": "b", "fields": [{ "source": "y", "target": "t" }] },
        ]
    });
    let json_field = crate::types::field("y", smeltd_core::ValueType::Json, None);
    let schema = Arc::new(arrow_schema::Schema::new(vec![
        arrow_schema::Field::new("x", DataType::Utf8, true),
        json_field,
    ]));
    let input = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(vec!["a"])),
            Arc::new(StringArray::from(vec!["{}"])),
        ],
    )
    .expect("batch");
    run_err(cfg, input).await;
}

/// Missing sources and names taken by kept fields fail at their key.
#[tokio::test]
async fn fields_are_checked_against_the_records() {
    let at = |i: usize, j: usize, k: &str| {
        KeyPath::root()
            .key("groups")
            .index(i)
            .key("fields")
            .index(j)
            .key(k)
    };
    let mut missing = quarters(false);
    missing["groups"][1]["fields"][1]["source"] = json!("nope");
    let err = run_err(missing, shops()).await;
    assert_eq!(err.location.path, Some(at(1, 1, "source")));
    assert!(err.summary.contains("nope"), "{}", err.summary);

    let mut type_clash = quarters(false);
    type_clash["type_field"] = json!("shop");
    let err = run_err(type_clash, shops()).await;
    assert_eq!(err.location.path, Some(KeyPath::root().key("type_field")));

    let mut target_clash = quarters(false);
    target_clash["groups"][0]["fields"][1]["target"] = json!("shop");
    let err = run_err(target_clash, shops()).await;
    assert_eq!(err.location.path, Some(at(0, 1, "target")));
    assert!(err.summary.contains("\"shop\""), "{}", err.summary);
}

/// Configs that can't run fail at build time, at the right key.
#[test]
fn bad_configs_fail_at_build() {
    let at = |i: usize, j: usize, k: &str| {
        KeyPath::root()
            .key("groups")
            .index(i)
            .key("fields")
            .index(j)
            .key(k)
    };
    let with = |path: &[&str], v: serde_json::Value| {
        let mut c = quarters(false);
        let mut slot = &mut c;
        for p in path {
            slot = match p.parse::<usize>() {
                Ok(i) => &mut slot[i],
                Err(_) => &mut slot[*p],
            };
        }
        *slot = v;
        c
    };
    let cases = [
        (
            with(&["type_field"], json!(" ")),
            KeyPath::root().key("type_field"),
        ),
        (with(&["groups"], json!([])), KeyPath::root().key("groups")),
        (
            with(&["groups", "1", "value"], json!("q1")),
            KeyPath::root().key("groups").index(1).key("value"),
        ),
        (
            with(&["groups", "0", "fields"], json!([])),
            KeyPath::root().key("groups").index(0).key("fields"),
        ),
        (
            with(&["groups", "0", "fields", "0", "source"], json!("")),
            at(0, 0, "source"),
        ),
        (
            with(&["groups", "0", "fields", "0", "target"], json!("")),
            at(0, 0, "target"),
        ),
        (
            with(&["groups", "1", "fields", "0", "source"], json!("q1_sales")),
            at(1, 0, "source"),
        ),
        (
            with(&["groups", "0", "fields", "1", "target"], json!("sales")),
            at(0, 1, "target"),
        ),
        (
            with(&["groups", "0", "fields", "0", "target"], json!("quarter")),
            at(0, 0, "target"),
        ),
    ];
    for (c, path) in cases {
        let err = build_err(c.clone());
        assert_eq!(err.location.path, Some(path), "{c}: {}", err.summary);
    }
}

/// Unknown keys are refused; `skip_empty` defaults to false.
#[test]
fn parses_config() {
    let mut v = quarters(false);
    v.as_object_mut().expect("obj").remove("skip_empty");
    let c: NormaliserConfig = serde_json::from_value(v.clone()).expect("parses");
    assert!(!c.skip_empty);
    assert_eq!(c.groups[1].fields[0].source, "q2_sales");
    v["extra"] = json!(1);
    assert!(serde_json::from_value::<NormaliserConfig>(v).is_err());
    let pair = json!({ "type_field": "g", "groups": [{ "value": "a", "fields": [{ "source": "x", "to": "y" }] }] });
    assert!(serde_json::from_value::<NormaliserConfig>(pair).is_err());
}

/// No input: no output; an empty batch gives an empty batch of the output
/// fields.
#[tokio::test]
async fn empty_input() {
    let out = collect(build(quarters(false)).expect("builds"), Vec::new())
        .await
        .expect("runs");
    assert!(out.is_empty());
    let out = collect(
        build(quarters(true)).expect("builds"),
        vec![shops().slice(0, 0)],
    )
    .await
    .expect("runs");
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].num_rows(), 0);
    assert_eq!(names(&out), ["shop", "quarter", "sales", "cost"]);
}

/// A full batch is sent in parts that stay within the batch size.
#[tokio::test]
async fn big_batches_are_split() {
    let rows = crate::pipeline::BATCH_ROWS;
    let n = Int64Array::from_iter_values((0..rows).map(|i| i as i64));
    let input = batch(vec![
        (
            "shop",
            Arc::new(StringArray::from_iter_values((0..rows).map(|_| "s"))),
        ),
        ("q1_sales", Arc::new(n.clone())),
        ("q1_cost", Arc::new(n.clone())),
        ("q2_sales", Arc::new(n.clone())),
        ("q2_cost", Arc::new(n)),
    ]);
    let out = collect(build(quarters(false)).expect("builds"), vec![input])
        .await
        .expect("runs");
    assert!(out.iter().all(|b| b.num_rows() <= rows));
    assert_eq!(
        out.iter().map(RecordBatch::num_rows).sum::<usize>(),
        2 * rows
    );
    let sales = texts(&out, "sales");
    assert_eq!(sales[2 * rows - 1], Some((rows - 1).to_string()));
}

/// A new set of incoming fields gets a new plan.
#[tokio::test]
async fn replans_on_new_fields() {
    replans(build(quarters(false)).expect("builds"), shops()).await;
}

/// Stops when the output closes.
#[tokio::test]
async fn stops_when_output_closes() {
    let node = build(quarters(false)).expect("builds");
    let (tx, rx) = async_channel::bounded(2);
    for _ in 0..2 {
        tx.try_send(shops()).expect("fits");
    }
    drop(tx);
    let (io, out) = io(Some(rx));
    drop(out);
    node.run(io).await.expect("ends cleanly");
}
