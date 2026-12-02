//! Tests of `number_range`.

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{
    ArrayRef, Decimal32Array, Decimal64Array, Decimal128Array, Decimal256Array, Float32Array,
    Float64Array, Int8Array, Int64Array, RecordBatch, StringArray, UInt64Array,
};
use datafusion::arrow::datatypes::i256;
use serde_json::json;
use smeltd_core::Diagnostic;

use super::*;
use crate::nodes::testing::{collect, config, io, replans};

/// Builds from JSON.
fn build(v: serde_json::Value) -> Result<Box<dyn Node>, Diagnostic> {
    NumberRange::build(config(v))
}

/// small `< 10`, medium `[10, 100)`, large `>= 100`, on field `x`.
fn sizes(default: Option<&str>) -> serde_json::Value {
    let mut v = json!({ "field": "x", "target": "r", "ranges": [
        { "upper": 10, "value": "small" },
        { "lower": 10, "upper": 100, "value": "medium" },
        { "lower": 100, "value": "large" }
    ] });
    if let Some(d) = default {
        v["default"] = json!(d);
    }
    v
}

/// One batch with column `x` holding `col`.
fn batch(col: ArrayRef) -> RecordBatch {
    RecordBatch::try_from_iter([("x", col)]).expect("batch")
}

/// Runs `config` over one batch of `col`; returns the `r` column.
async fn labels(config: serde_json::Value, col: ArrayRef) -> Vec<Option<String>> {
    let node = build(config).expect("builds");
    let out = collect(node, vec![batch(col)]).await.expect("runs");
    out[0]
        .column_by_name("r")
        .expect("r")
        .as_string::<i32>()
        .iter()
        .map(|v| v.map(str::to_owned))
        .collect()
}

/// `Some(s)` for each label, `None` for `"-"`.
fn want(v: &[&str]) -> Vec<Option<String>> {
    v.iter()
        .map(|s| (*s != "-").then(|| (*s).to_owned()))
        .collect()
}

/// Runs a config expected to fail at build time.
fn build_err(v: serde_json::Value) -> Diagnostic {
    match build(v) {
        Ok(_) => panic!("should not build"),
        Err(d) => d,
    }
}

/// Runs over `col`, expecting the run to fail.
async fn run_err(config: serde_json::Value, col: ArrayRef) -> Diagnostic {
    collect(build(config).expect("builds"), vec![batch(col)])
        .await
        .expect_err("should fail")
}

/// Integers land in their range; bounds go to the upper range.
#[tokio::test]
async fn integers_by_range() {
    let col = Arc::new(Int64Array::from(vec![
        Some(-5),
        Some(9),
        Some(10),
        Some(99),
        Some(100),
        Some(i64::MAX),
        None,
    ]));
    assert_eq!(
        labels(sizes(None), col).await,
        want(&["small", "small", "medium", "medium", "large", "large", "-"])
    );
}

/// A value in no range gets `default`; without one it's null; null stays null.
#[tokio::test]
async fn gaps_use_default() {
    let cfg = |d: Option<&str>| {
        let mut v = json!({ "field": "x", "target": "r", "ranges": [
            { "lower": 0, "upper": 10, "value": "a" },
            { "lower": 20, "upper": 30, "value": "b" }
        ] });
        if let Some(d) = d {
            v["default"] = json!(d);
        }
        v
    };
    let col = || -> ArrayRef {
        Arc::new(Int64Array::from(vec![
            Some(-1),
            Some(15),
            Some(25),
            Some(30),
            None,
        ]))
    };
    assert_eq!(
        labels(cfg(Some("other")), col()).await,
        want(&["other", "other", "b", "other", "-"])
    );
    assert_eq!(
        labels(cfg(None), col()).await,
        want(&["-", "-", "b", "-", "-"])
    );
}

/// Fractional bounds on integer fields: `>= 2.5` means `>= 3`, `< 2.5`
/// means `<= 2`.
#[tokio::test]
async fn fractional_bounds_on_integers() {
    let cfg = json!({ "field": "x", "target": "r", "ranges": [
        { "upper": 2.5, "value": "lo" },
        { "lower": 2.5, "value": "hi" }
    ] });
    let col = Arc::new(Int64Array::from(vec![2, 3, -3]));
    assert_eq!(labels(cfg, col).await, want(&["lo", "hi", "lo"]));
}

/// Bounds outside a small integer type still compare right.
#[tokio::test]
async fn bounds_past_the_type() {
    let cfg = json!({ "field": "x", "target": "r", "default": "none", "ranges": [
        { "lower": -1000, "upper": -200, "value": "never" },
        { "lower": -200, "upper": 1000, "value": "all" },
        { "lower": 1000, "value": "never2" }
    ] });
    let col = Arc::new(Int8Array::from(vec![i8::MIN, 0, i8::MAX]));
    assert_eq!(labels(cfg, col).await, want(&["all", "all", "all"]));
    let below = json!({ "field": "x", "target": "r", "default": "none", "ranges": [
        { "upper": -1000, "value": "never" }
    ] });
    let col = Arc::new(Int8Array::from(vec![i8::MIN]));
    assert_eq!(labels(below, col).await, want(&["none"]));
    let unsigned = json!({ "field": "x", "target": "r", "ranges": [
        { "lower": -5, "upper": 1e30, "value": "any" }
    ] });
    let col = Arc::new(UInt64Array::from(vec![0, u64::MAX]));
    assert_eq!(labels(unsigned, col).await, want(&["any", "any"]));
}

/// Floats: NaN goes to `default`, -0.0 counts as 0, infinities are in the
/// open-ended ranges.
#[tokio::test]
async fn floats() {
    let cfg = json!({ "field": "x", "target": "r", "default": "odd", "ranges": [
        { "upper": 0, "value": "neg" },
        { "lower": 0, "upper": 0.1, "value": "tiny" },
        { "lower": 0.1, "value": "big" }
    ] });
    let col = Arc::new(Float64Array::from(vec![
        Some(-0.0),
        Some(0.0),
        Some(-1e-300),
        Some(0.1),
        Some(f64::NAN),
        Some(f64::INFINITY),
        Some(f64::NEG_INFINITY),
        None,
    ]));
    assert_eq!(
        labels(cfg.clone(), col).await,
        want(&["tiny", "tiny", "neg", "big", "odd", "big", "neg", "-"])
    );
    let col = Arc::new(Float32Array::from(vec![-0.0_f32, 0.05, f32::NAN]));
    assert_eq!(labels(cfg, col).await, want(&["tiny", "tiny", "odd"]));
}

/// Without `default`, NaN becomes null.
#[tokio::test]
async fn nan_without_default() {
    let cfg = json!({ "field": "x", "target": "r", "ranges": [{ "lower": 0, "value": "pos" }] });
    let col = Arc::new(Float64Array::from(vec![f64::NAN, 1.0]));
    assert_eq!(labels(cfg, col).await, want(&["-", "pos"]));
}

/// Decimals of every width compare against exact bounds, rounded to the
/// field's scale.
#[tokio::test]
async fn decimals() {
    let cfg = || {
        json!({ "field": "x", "target": "r", "default": "other", "ranges": [
            { "upper": 0.1, "value": "lo" },
            { "lower": 0.1, "upper": 1.005, "value": "mid" },
            { "lower": 1.005, "upper": 1e40, "value": "hi" }
        ] })
    };
    // Scale 2: 1.005 rounds up to 1.01.
    let d128: ArrayRef = Arc::new(
        Decimal128Array::from(vec![Some(9), Some(10), Some(100), Some(101), None])
            .with_precision_and_scale(10, 2)
            .expect("decimal"),
    );
    assert_eq!(
        labels(cfg(), d128).await,
        want(&["lo", "mid", "mid", "hi", "-"])
    );
    let d32: ArrayRef = Arc::new(
        Decimal32Array::from(vec![9, 10, 101])
            .with_precision_and_scale(5, 2)
            .expect("decimal"),
    );
    assert_eq!(labels(cfg(), d32).await, want(&["lo", "mid", "hi"]));
    let d64: ArrayRef = Arc::new(
        Decimal64Array::from(vec![9, 10, 101])
            .with_precision_and_scale(12, 2)
            .expect("decimal"),
    );
    assert_eq!(labels(cfg(), d64).await, want(&["lo", "mid", "hi"]));
    let big = i256::from_string(&"9".repeat(43)).expect("i256");
    let d256: ArrayRef = Arc::new(
        Decimal256Array::from(vec![i256::from_i128(9), i256::from_i128(101), big])
            .with_precision_and_scale(45, 2)
            .expect("decimal"),
    );
    assert_eq!(labels(cfg(), d256).await, want(&["lo", "hi", "other"]));
}

/// A bound past a decimal's precision is open on that side.
#[tokio::test]
async fn decimal_bounds_past_precision() {
    let cfg = json!({ "field": "x", "target": "r", "default": "none", "ranges": [
        { "lower": -1e10, "upper": 1e10, "value": "all" }
    ] });
    let col: ArrayRef = Arc::new(
        Decimal128Array::from(vec![-999, 999])
            .with_precision_and_scale(3, 0)
            .expect("decimal"),
    );
    assert_eq!(labels(cfg, col).await, want(&["all", "all"]));
    let cfg = json!({ "field": "x", "target": "r", "default": "none", "ranges": [
        { "lower": 1e10, "value": "never" }
    ] });
    let col: ArrayRef = Arc::new(
        Decimal128Array::from(vec![999])
            .with_precision_and_scale(3, 0)
            .expect("decimal"),
    );
    assert_eq!(labels(cfg, col).await, want(&["none"]));
}

/// One range open on both ends takes every non-null value.
#[tokio::test]
async fn fully_open_range() {
    let cfg = json!({ "field": "x", "target": "r", "ranges": [{ "value": "any" }] });
    let col = Arc::new(Int64Array::from(vec![Some(i64::MIN), None]));
    assert_eq!(labels(cfg, col).await, want(&["any", "-"]));
}

/// The label field is appended after the input's fields.
#[tokio::test]
async fn appends_text_field() {
    let node = build(sizes(None)).expect("builds");
    let input = RecordBatch::try_from_iter([
        ("x", Arc::new(Int64Array::from(vec![5])) as ArrayRef),
        ("s", Arc::new(StringArray::from(vec!["k"])) as ArrayRef),
    ])
    .expect("batch");
    let out = collect(node, vec![input]).await.expect("runs");
    let schema = out[0].schema();
    let names: Vec<_> = schema.fields().iter().map(|f| f.name().as_str()).collect();
    assert_eq!(names, ["x", "s", "r"]);
    assert_eq!(schema.field(2).data_type(), &DataType::Utf8);
}

/// Works across batches whose fields change.
#[tokio::test]
async fn replans_on_new_fields() {
    let node = build(sizes(None)).expect("builds");
    replans(node, batch(Arc::new(Int64Array::from(vec![5, 50, 500])))).await;
}

/// Empty names, no ranges, empty and reversed ranges fail to build.
#[test]
fn rejects_bad_config() {
    let d = build_err(json!({ "field": " ", "target": "r", "ranges": [{ "value": "a" }] }));
    assert_eq!(d.location.path, Some(KeyPath::root().key("field")));
    let d = build_err(json!({ "field": "x", "target": "", "ranges": [{ "value": "a" }] }));
    assert_eq!(d.location.path, Some(KeyPath::root().key("target")));
    let d = build_err(json!({ "field": "x", "target": "r", "ranges": [] }));
    assert!(d.summary.contains("at least one range"), "{}", d.summary);
    for (lower, upper) in [(5, 5), (6, 5)] {
        let d = build_err(json!({ "field": "x", "target": "r", "ranges": [
            { "lower": lower, "upper": upper, "value": "a" }
        ] }));
        assert!(d.summary.contains("holds no value"), "{}", d.summary);
        assert_eq!(
            d.location.path,
            Some(KeyPath::root().key("ranges").index(0).key("upper"))
        );
    }
}

/// Overlaps fail to build, pointing at the later of the two ranges;
/// touching ranges and gaps are fine.
#[test]
fn rejects_overlaps() {
    let ranges = |r: serde_json::Value| json!({ "field": "x", "target": "r", "ranges": r });
    let cases = [
        (
            json!([{ "lower": 0, "upper": 10, "value": "a" }, { "lower": 5, "upper": 20, "value": "b" }]),
            1,
        ),
        (
            json!([{ "lower": 5, "upper": 20, "value": "b" }, { "lower": 0, "upper": 10, "value": "a" }]),
            1,
        ),
        (
            json!([{ "upper": 10, "value": "a" }, { "upper": 5, "value": "b" }]),
            1,
        ),
        (
            json!([{ "lower": 1, "value": "a" }, { "lower": 3, "upper": 4, "value": "b" }]),
            1,
        ),
        (
            json!([{ "lower": 0, "upper": 1, "value": "a" }, { "value": "b" }, { "lower": 8, "value": "c" }]),
            1,
        ),
        (
            json!([{ "lower": 0, "upper": 1, "value": "a" }, { "lower": 2, "upper": 9, "value": "b" }, { "lower": 3, "upper": 4, "value": "c" }]),
            2,
        ),
    ];
    for (r, at) in cases {
        let d = build_err(ranges(r.clone()));
        assert!(d.summary.contains("overlaps"), "{r}: {}", d.summary);
        assert_eq!(
            d.location.path,
            Some(KeyPath::root().key("ranges").index(at)),
            "{r}"
        );
    }
    build(ranges(json!([
        { "lower": 10, "upper": 20, "value": "b" },
        { "upper": 10, "value": "a" },
        { "lower": 25, "value": "c" }
    ])))
    .expect("touching and gaps are fine");
    build(ranges(json!([
        { "lower": 0.1, "upper": 0.2, "value": "a" },
        { "lower": 0.2, "upper": 0.3, "value": "b" }
    ])))
    .expect("exact decimal bounds touch");
}

/// A missing field or a non-number field fails at run time.
#[tokio::test]
async fn rejects_bad_field() {
    let d = run_err(sizes(None), Arc::new(StringArray::from(vec!["1"]))).await;
    assert!(d.summary.contains("not a number"), "{}", d.summary);
    assert_eq!(d.location.path, Some(KeyPath::root().key("field")));
    let cfg = json!({ "field": "nope", "target": "r", "ranges": [{ "value": "a" }] });
    let d = run_err(cfg, Arc::new(Int64Array::from(vec![1]))).await;
    assert_eq!(d.location.path, Some(KeyPath::root().key("field")));
}

/// The target can't clash with an incoming field.
#[tokio::test]
async fn rejects_target_clash() {
    let cfg = json!({ "field": "x", "target": "x", "ranges": [{ "value": "a" }] });
    let d = run_err(cfg, Arc::new(Int64Array::from(vec![1]))).await;
    assert_eq!(d.location.path, Some(KeyPath::root().key("target")));
}

/// Unknown keys are refused.
#[test]
fn rejects_unknown_keys() {
    let v = json!({ "field": "x", "target": "r", "ranges": [{ "value": "a", "to": 3 }] });
    assert!(serde_json::from_value::<NumberRangeConfig>(v).is_err());
}

/// Stops when the output closes.
#[tokio::test]
async fn stops_when_output_closes() {
    let node = build(sizes(None)).expect("builds");
    let (tx, rx) = async_channel::bounded(2);
    for _ in 0..2 {
        tx.try_send(batch(Arc::new(Int64Array::from(vec![1]))))
            .expect("fits");
    }
    drop(tx);
    let (io, out) = io(Some(rx));
    drop(out);
    node.run(io).await.expect("ends cleanly");
}
