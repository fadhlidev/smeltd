//! Tests of `calculator`.

use std::sync::Arc;

use arrow_array::{
    ArrayRef, Date32Array, Decimal128Array, Float64Array, Int32Array, Int64Array, RecordBatch,
    StringArray,
};
use arrow_cast::display::{ArrayFormatter, FormatOptions};
use arrow_schema::DataType;
use serde_json::json;
use smeltd_core::Diagnostic;
use smeltd_spec::Movement;

use super::*;
use crate::nodes::testing::{collect, config, io};
use crate::pipeline::{ERROR_CODE, ERROR_FIELD, ERROR_MESSAGE, Output};

/// Builds from JSON.
fn build(v: serde_json::Value) -> Result<Box<dyn Node>, Diagnostic> {
    Calculator::build(config(v))
}

/// Path and message of a build error.
fn problem(v: serde_json::Value) -> (String, String) {
    let d = build(v).err().expect("invalid");
    let p = d.location.path.map(|p| p.to_string()).unwrap_or_default();
    (p, d.summary)
}

/// `price` (float), `qty` (int32), `d` (date), `s` (text), `m` (decimal 2).
fn batch() -> RecordBatch {
    let price: ArrayRef = Arc::new(Float64Array::from(vec![Some(2.5), Some(-1.0), None]));
    let qty: ArrayRef = Arc::new(Int32Array::from(vec![Some(4), Some(0), Some(3)]));
    let d: ArrayRef = Arc::new(Date32Array::from(vec![19_754, 0, 19_783])); // 2024-02-01, 1970-01-01, 2024-03-01
    let s: ArrayRef = Arc::new(StringArray::from(vec![Some("a"), None, Some("c")]));
    let m: ArrayRef = Arc::new(
        Decimal128Array::from(vec![1_005, -250, 1])
            .with_precision_and_scale(38, 2)
            .expect("decimal"),
    );
    RecordBatch::try_from_iter([("price", price), ("qty", qty), ("d", d), ("s", s), ("m", m)])
        .expect("batch")
}

/// Column `name` of `b` as text.
fn col(b: &RecordBatch, name: &str) -> Vec<String> {
    let c = b.column_by_name(name).expect("column");
    let opts = FormatOptions::default().with_null("null");
    let f = ArrayFormatter::try_new(c.as_ref(), &opts).expect("formatter");
    (0..b.num_rows()).map(|r| f.value(r).to_string()).collect()
}

/// Runs a config over [`batch`].
async fn run(fields: serde_json::Value) -> Result<RecordBatch, Diagnostic> {
    let node = build(json!({ "fields": fields })).expect("build");
    let mut out = collect(node, vec![batch()]).await?;
    Ok(out.remove(0))
}

/// Arithmetic with fields and constants, typed like Arrow types them.
#[tokio::test]
async fn computes_arithmetic() {
    let b = run(json!([
        { "name": "total", "op": "mul", "a": "price", "b": "qty" },
        { "name": "plus", "op": "add", "a": "qty", "value": 10 },
        { "name": "half", "op": "div", "a": "qty", "value": 2 },
        { "name": "rest", "op": "rem", "a": "qty", "value": 3 },
        { "name": "minus", "op": "sub", "a": "m", "value": 1 },
        { "name": "neg", "op": "neg", "a": "qty" },
        { "name": "abs", "op": "abs", "a": "price" },
        { "name": "r", "op": "round", "a": "m", "digits": 1 },
        { "name": "same", "op": "copy", "a": "s" }
    ]))
    .await
    .expect("runs");
    assert_eq!(col(&b, "total"), ["10.0", "-0.0", "null"]);
    assert_eq!(col(&b, "plus"), ["14", "10", "13"]);
    assert_eq!(
        b.schema()
            .field_with_name("half")
            .expect("half")
            .data_type(),
        &DataType::Float64
    );
    assert_eq!(col(&b, "half"), ["2.0", "0.0", "1.5"]);
    assert_eq!(col(&b, "rest"), ["1", "0", "0"]);
    assert_eq!(col(&b, "minus"), ["9.05", "-3.50", "-0.99"]);
    assert_eq!(col(&b, "neg"), ["-4", "0", "-3"]);
    assert_eq!(col(&b, "abs"), ["2.5", "1.0", "null"]);
    assert_eq!(col(&b, "r"), ["10.1", "-2.5", "0.0"]);
    assert_eq!(col(&b, "same"), ["a", "null", "c"]);
    assert_eq!(b.num_columns(), 5 + 9);
}

/// Date ops and text joining.
#[tokio::test]
async fn computes_dates_and_text() {
    let b = run(json!([
        { "name": "later", "op": "add_days", "a": "d", "value": 30 },
        { "name": "back", "op": "add_days", "a": "d", "b": "neg" },
        { "name": "neg", "op": "neg", "a": "qty" },
        { "name": "gap", "op": "days_between", "a": "d", "b": "later" },
        { "name": "y", "op": "year", "a": "d" },
        { "name": "mo", "op": "month", "a": "d" },
        { "name": "dd", "op": "day", "a": "d" },
        { "name": "tag", "op": "concat", "a": "s", "value": "-x" },
        { "name": "both", "op": "concat", "a": "s", "b": "qty" }
    ]))
    .await;
    // `back` uses `neg` before it is computed.
    let d = b.expect_err("order matters");
    assert!(d.summary.contains("\"neg\""), "{}", d.summary);

    let b = run(json!([
        { "name": "later", "op": "add_days", "a": "d", "value": 30 },
        { "name": "neg", "op": "neg", "a": "qty" },
        { "name": "back", "op": "add_days", "a": "d", "b": "neg" },
        { "name": "gap", "op": "days_between", "a": "d", "b": "later" },
        { "name": "y", "op": "year", "a": "d" },
        { "name": "mo", "op": "month", "a": "d" },
        { "name": "dd", "op": "day", "a": "d" },
        { "name": "tag", "op": "concat", "a": "s", "value": "-x" },
        { "name": "both", "op": "concat", "a": "s", "b": "qty" }
    ]))
    .await
    .expect("runs");
    assert_eq!(col(&b, "later"), ["2024-03-02", "1970-01-31", "2024-03-31"]);
    assert_eq!(col(&b, "back"), ["2024-01-28", "1970-01-01", "2024-02-27"]);
    assert_eq!(col(&b, "gap"), ["30", "30", "30"]);
    assert_eq!(col(&b, "y"), ["2024", "1970", "2024"]);
    assert_eq!(col(&b, "mo"), ["2", "1", "3"]);
    assert_eq!(col(&b, "dd"), ["1", "1", "1"]);
    assert_eq!(col(&b, "tag"), ["a-x", "null", "c-x"]);
    assert_eq!(col(&b, "both"), ["a4", "null", "c3"]);
}

/// `remove: true` fields feed later ones but aren't sent; incoming columns
/// are shared, not copied.
#[tokio::test]
async fn removed_fields_feed_later_ones() {
    let node = build(json!({ "fields": [
        { "name": "t", "op": "mul", "a": "price", "value": 2, "remove": true },
        { "name": "u", "op": "add", "a": "t", "value": 1 }
    ] }))
    .expect("build");
    let input = batch();
    let out = collect(node, vec![input.clone(), input.clone()])
        .await
        .expect("runs");
    let b = &out[0];
    assert!(b.column_by_name("t").is_none());
    assert_eq!(col(b, "u"), ["6.0", "-1.0", "null"]);
    for c in 0..input.num_columns() {
        assert!(
            Arc::ptr_eq(b.column(c), input.column(c)),
            "column {c} copied"
        );
    }
    assert_eq!(out[1].num_rows(), 3);
}

/// Records dividing by a 0 field go to the error link, once each, with the
/// first field that divided by 0; the rest pass.
#[tokio::test]
async fn division_by_zero_is_rejected() {
    let node = build(json!({ "fields": [
        { "name": "q", "op": "div", "a": "price", "b": "qty" },
        { "name": "r", "op": "rem", "a": "qty", "b": "qty" }
    ] }))
    .expect("build");
    let (tx, rx) = async_channel::bounded(1);
    tx.try_send(batch()).expect("fits");
    drop(tx);
    let (mut nio, out) = io(Some(rx));
    let mut output = Output::new(Movement::Copy, Arc::default());
    let (ok_tx, ok_rx) = async_channel::bounded(4);
    let (err_tx, err_rx) = async_channel::bounded(4);
    output.connect(None, ok_tx);
    output.connect_error(vec![err_tx]);
    nio.output = output;
    drop(out);
    node.run(nio).await.expect("runs");
    let ok = ok_rx.try_recv().expect("passed");
    assert_eq!(ok.num_rows(), 2);
    assert_eq!(col(&ok, "q"), ["0.625", "null"]);
    assert_eq!(col(&ok, "r"), ["0", "0"]);
    let bad = err_rx.try_recv().expect("rejected");
    assert_eq!(bad.num_rows(), 1);
    assert_eq!(col(&bad, "price"), ["-1.0"]);
    assert_eq!(col(&bad, ERROR_CODE), ["division_by_zero"]);
    assert_eq!(col(&bad, ERROR_FIELD), ["q"]);
    assert_eq!(col(&bad, ERROR_MESSAGE), ["\"q\" divides by 0."]);
}

/// Without an error link, dividing by 0 fails the node.
#[tokio::test]
async fn division_by_zero_fails_without_error_link() {
    let d = run(json!([{ "name": "q", "op": "div", "a": "price", "b": "qty" }]))
        .await
        .expect_err("fails");
    assert!(format!("{d:?}").contains("divides by 0"), "{d:?}");
}

/// Integer overflow fails the node, naming the field.
#[tokio::test]
async fn overflow_fails() {
    let d = run(json!([{ "name": "big", "op": "mul", "a": "qty", "value": i64::MAX }]))
        .await
        .expect_err("overflows");
    assert_eq!(d.summary, "\"big\" could not be calculated.");
    let node = build(json!({ "fields": [{ "name": "x", "op": "abs", "a": "n" }] })).expect("build");
    let n: ArrayRef = Arc::new(Int64Array::from(vec![i64::MIN]));
    let b = RecordBatch::try_from_iter([("n", n)]).expect("batch");
    assert!(collect(node, vec![b]).await.is_err());
}

/// Mistakes found once the incoming fields are known.
#[tokio::test]
async fn run_time_mistakes() {
    let msg = |fields| async move { run(fields).await.expect_err("fails").summary };
    assert_eq!(
        msg(json!([{ "name": "x", "op": "neg", "a": "prise" }])).await,
        "There is no field \"prise\" here. Did you mean \"price\"?"
    );
    assert_eq!(
        msg(json!([{ "name": "x", "op": "add", "a": "s", "value": 1 }])).await,
        "\"s\" needs a number here, but it is text."
    );
    assert_eq!(
        msg(json!([{ "name": "x", "op": "add", "a": "qty", "b": "d" }])).await,
        "\"d\" needs a number here, but it is a date."
    );
    assert_eq!(
        msg(json!([{ "name": "x", "op": "add_days", "a": "d", "value": "z" }])).await,
        "\"value\" needs a whole number of days here, but it is text."
    );
    assert_eq!(
        msg(json!([{ "name": "x", "op": "div", "a": "qty", "value": 0 }])).await,
        "\"value\" can't be used: it divides by 0."
    );
    assert!(
        msg(json!([{ "name": "price", "op": "neg", "a": "qty" }]))
            .await
            .contains("already have a field \"price\"")
    );
}

/// Config mistakes, found while validating.
#[test]
fn definition_mistakes() {
    let f = |extra: serde_json::Value| {
        let mut base = json!({ "name": "x", "op": "add", "a": "p", "b": "q" });
        for (k, v) in extra.as_object().expect("object") {
            if v.is_null() {
                base.as_object_mut().expect("object").remove(k);
            } else {
                base[k] = v.clone();
            }
        }
        problem(json!({ "fields": [base] }))
    };
    assert_eq!(
        problem(json!({ "fields": [] })).1,
        "Add at least one field to compute."
    );
    assert_eq!(f(json!({ "name": " " })).0, "fields[0].name");
    assert_eq!(f(json!({ "a": "" })).0, "fields[0].a");
    assert_eq!(f(json!({ "b": "" })).0, "fields[0].b");
    assert_eq!(f(json!({ "value": 1 })).0, "fields[0].value");
    assert_eq!(f(json!({ "b": null })).0, "fields[0].op");
    assert_eq!(f(json!({ "op": "neg" })).0, "fields[0].b");
    assert_eq!(
        f(json!({ "op": "neg", "b": null, "value": 2 })).0,
        "fields[0].value"
    );
    assert_eq!(f(json!({ "digits": 2 })).0, "fields[0].digits");
    assert_eq!(
        f(json!({ "op": "round", "b": null, "digits": 16 })).1,
        "\"digits\" must be between 0 and 15."
    );
    let twice = problem(json!({ "fields": [
        { "name": "x", "op": "neg", "a": "p" },
        { "name": "x", "op": "neg", "a": "p" }
    ] }));
    assert_eq!(twice.0, "fields[1].name");
    let bad = json!({ "fields": [{ "name": "x", "op": "pow", "a": "p" }] });
    assert!(serde_json::from_value::<CalculatorConfig>(bad).is_err());
}

/// The plan is reused for the same fields and rebuilt for new ones.
#[tokio::test]
async fn replans_when_fields_change() {
    let node = build(json!({ "fields": [{ "name": "y", "op": "add", "a": "x", "value": 1 }] }))
        .expect("build");
    let ints: ArrayRef = Arc::new(Int64Array::from(vec![1]));
    let floats: ArrayRef = Arc::new(Float64Array::from(vec![1.5]));
    let a = RecordBatch::try_from_iter([("x", ints)]).expect("batch");
    let b = RecordBatch::try_from_iter([("x", floats)]).expect("batch");
    let out = collect(node, vec![a.clone(), a, b]).await.expect("runs");
    assert_eq!(col(&out[1], "y"), ["2"]);
    assert_eq!(col(&out[2], "y"), ["2.5"]);
}

/// Downstream that stops listening ends the node quietly.
#[tokio::test]
async fn stops_when_downstream_closes() {
    let node =
        build(json!({ "fields": [{ "name": "y", "op": "neg", "a": "qty" }] })).expect("build");
    let (tx, rx) = async_channel::bounded(2);
    tx.try_send(batch()).expect("fits");
    tx.try_send(batch()).expect("fits");
    drop(tx);
    let (nio, out) = io(Some(rx));
    drop(out);
    node.run(nio).await.expect("quiet");
}

/// Later batches reuse the plan; new incoming fields get a new one.
#[tokio::test]
async fn replans_only_when_fields_change() {
    let node =
        build(json!({ "fields": [{ "name": "plus", "op": "add", "a": "qty", "value": 10 }] }))
            .expect("build");
    crate::nodes::testing::replans(node, batch()).await;
}
