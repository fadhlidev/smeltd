//! Tests of `record_denormaliser`.

use std::sync::Arc;

use arrow_array::{Array, ArrayRef, Int64Array, RecordBatch, StringArray};
use arrow_schema::DataType;
use serde_json::json;
use smeltd_core::Diagnostic;

use super::*;
use crate::nodes::testing::{collect, config};

/// Builds from JSON.
fn build(v: serde_json::Value) -> Result<Box<dyn Node>, Diagnostic> {
    RecordDenormaliser::build(config(v))
}

/// One batch of `id`, `key`, `value` (text) and `n` (integer).
fn batch(
    id: &[i64],
    key: &[Option<&str>],
    value: &[Option<&str>],
    n: &[Option<i64>],
) -> RecordBatch {
    let id: ArrayRef = Arc::new(Int64Array::from(id.to_vec()));
    let key: ArrayRef = Arc::new(StringArray::from(key.to_vec()));
    let value: ArrayRef = Arc::new(StringArray::from(value.to_vec()));
    let n: ArrayRef = Arc::new(Int64Array::from(n.to_vec()));
    RecordBatch::try_from_iter([("id", id), ("key", key), ("value", value), ("n", n)])
        .expect("batch")
}

/// Two people over two batches, person 1 split across them, sorted on id.
fn people() -> Vec<RecordBatch> {
    vec![
        batch(
            &[1, 1, 1],
            &[Some("name"), Some("age"), Some("phone")],
            &[Some("ann"), Some("41"), Some("111")],
            &[Some(1), Some(2), Some(3)],
        ),
        batch(
            &[1, 2, 2],
            &[Some("phone"), Some("name"), Some("other")],
            &[Some("222"), Some("bob"), Some("x")],
            &[Some(4), Some(5), Some(6)],
        ),
    ]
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

/// Names, ages and phones of [`people`].
fn person_config(sorted: bool) -> serde_json::Value {
    json!({
        "group": ["id"],
        "key_field": "key",
        "sorted": sorted,
        "targets": [
            { "name": "name", "key_value": "name", "value_field": "value" },
            { "name": "age", "key_value": "age", "value_field": "value", "type": "integer" },
            { "name": "phones", "key_value": "phone", "value_field": "value", "aggregate": "concat", "separator": "|" },
            { "name": "last_phone", "key_value": "phone", "value_field": "value", "aggregate": "last" },
        ]
    })
}

/// Both modes: one record per group, the group field then the targets,
/// missing keys null, unknown keys ignored, `age` converted.
#[tokio::test]
async fn one_record_per_group_with_a_field_per_key() {
    for sorted in [true, false] {
        let out = collect(build(person_config(sorted)).expect("builds"), people())
            .await
            .expect("runs");
        let names: Vec<String> = out[0]
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect();
        assert_eq!(
            names,
            ["id", "name", "age", "phones", "last_phone"],
            "sorted {sorted}"
        );
        let mut rows: Vec<_> = texts(&out, "id")
            .into_iter()
            .zip(texts(&out, "name"))
            .zip(texts(&out, "age"))
            .zip(texts(&out, "phones"))
            .zip(texts(&out, "last_phone"))
            .collect();
        rows.sort();
        let s = |v: &str| Some(v.to_owned());
        assert_eq!(
            rows,
            [
                ((((s("1"), s("ann")), s("41")), s("111|222")), s("222")),
                ((((s("2"), s("bob")), None), None), None),
            ],
            "sorted {sorted}"
        );
        assert_eq!(
            out[0].column_by_name("age").expect("age").data_type(),
            &DataType::Int64
        );
    }
}

/// Number folds over a number field; `count` counts matching values only.
#[tokio::test]
async fn number_folds() {
    let cfg = json!({
        "group": ["id"], "key_field": "key", "sorted": true,
        "targets": [
            { "name": "total", "key_value": "phone", "value_field": "n", "aggregate": "sum" },
            { "name": "lo", "key_value": "phone", "value_field": "n", "aggregate": "min" },
            { "name": "hi", "key_value": "phone", "value_field": "n", "aggregate": "max" },
            { "name": "phones", "key_value": "phone", "value_field": "n", "aggregate": "count" },
            { "name": "first", "key_value": "phone", "value_field": "n" },
        ]
    });
    let out = collect(build(cfg).expect("builds"), people())
        .await
        .expect("runs");
    assert_eq!(texts(&out, "total"), want(&["7", "-"]));
    assert_eq!(texts(&out, "lo"), want(&["3", "-"]));
    assert_eq!(texts(&out, "hi"), want(&["4", "-"]));
    assert_eq!(texts(&out, "phones"), want(&["2", "0"]));
    assert_eq!(texts(&out, "first"), want(&["3", "-"]));
}

/// Non-text keys compare as text; no group fields: one record overall.
#[tokio::test]
async fn number_keys_and_one_group() {
    let cfg = json!({
        "key_field": "n",
        "targets": [
            { "name": "two", "key_value": "2", "value_field": "value" },
            { "name": "five", "key_value": "5", "value_field": "value" },
        ]
    });
    let out = collect(build(cfg).expect("builds"), people())
        .await
        .expect("runs");
    assert_eq!(texts(&out, "two"), want(&["41"]));
    assert_eq!(texts(&out, "five"), want(&["bob"]));
    assert_eq!(out[0].num_columns(), 2);
}

/// Null keys feed no target and still make their group.
#[tokio::test]
async fn null_keys_feed_nothing() {
    let input = vec![batch(
        &[1, 2],
        &[None, Some("name")],
        &[Some("x"), Some("y")],
        &[None, None],
    )];
    let cfg = json!({
        "group": ["id"], "key_field": "key",
        "targets": [{ "name": "name", "key_value": "name", "value_field": "value" }]
    });
    let out = collect(build(cfg).expect("builds"), input)
        .await
        .expect("runs");
    let mut got: Vec<_> = texts(&out, "id")
        .into_iter()
        .zip(texts(&out, "name"))
        .collect();
    got.sort();
    assert_eq!(
        got,
        [
            (Some("1".into()), None),
            (Some("2".into()), Some("y".into()))
        ]
    );
}

/// No input: no output.
#[tokio::test]
async fn nothing_in_nothing_out() {
    let out = collect(build(person_config(false)).expect("builds"), Vec::new())
        .await
        .expect("runs");
    assert!(out.is_empty());
}

/// A value that doesn't fit the target type fails, naming the target.
#[tokio::test]
async fn bad_value_fails_naming_the_target() {
    let cfg = json!({
        "group": ["id"], "key_field": "key",
        "targets": [{ "name": "nm", "key_value": "name", "value_field": "value", "type": "integer" }]
    });
    let err = collect(build(cfg).expect("builds"), people())
        .await
        .expect_err("fails");
    assert!(err.summary.contains("\"nm\""), "{}", err.summary);
    assert!(err.summary.contains("ann"), "{}", err.summary);
    assert_eq!(
        err.location.path,
        Some(KeyPath::root().key("targets").index(0).key("type"))
    );
}

/// A format is applied with the type; a target already of its type stays.
#[tokio::test]
async fn format_and_same_type() {
    let input = vec![batch(
        &[1],
        &[Some("day")],
        &[Some("02/03/2024")],
        &[Some(9)],
    )];
    let cfg = json!({
        "group": ["id"], "key_field": "key",
        "targets": [
            { "name": "d", "key_value": "day", "value_field": "value", "type": "date", "format": { "mask": "%d/%m/%Y" } },
            { "name": "n", "key_value": "day", "value_field": "n", "type": "integer" },
            { "name": "b", "key_value": "day", "value_field": "n", "type": "big_number", "scale": 2 },
        ]
    });
    let out = collect(build(cfg).expect("builds"), input)
        .await
        .expect("runs");
    assert_eq!(texts(&out, "d"), want(&["2024-03-02"]));
    assert_eq!(texts(&out, "n"), want(&["9"]));
    assert_eq!(texts(&out, "b"), want(&["9.00"]));
    assert_eq!(
        out[0].column_by_name("d").expect("d").data_type(),
        &DataType::Date32
    );
}

/// A format that can't apply fails when the plan is made.
#[tokio::test]
async fn impossible_type_fails() {
    let input = vec![batch(&[1], &[Some("x")], &[Some("a")], &[Some(1)])];
    let cfg = json!({
        "group": ["id"], "key_field": "key",
        "targets": [{ "name": "b", "key_value": "x", "value_field": "n", "type": "string", "format": { "mask": "yyyy-mm-dd" } }]
    });
    let err = collect(build(cfg).expect("builds"), input)
        .await
        .expect_err("fails");
    assert_eq!(
        err.location
            .path
            .as_ref()
            .map(|p| p.to_string().starts_with("targets[0]")),
        Some(true),
        "{err:?}"
    );
}

/// Missing fields and `sum` over text fail against the records.
#[tokio::test]
async fn fields_are_checked_against_the_records() {
    let base = |targets: serde_json::Value, key: &str| json!({ "group": ["id"], "key_field": key, "targets": targets });
    let one = json!([{ "name": "t", "key_value": "a", "value_field": "value" }]);
    let cases = [
        (base(one.clone(), "nope"), KeyPath::root().key("key_field")),
        (
            base(
                json!([{ "name": "t", "key_value": "a", "value_field": "nope" }]),
                "key",
            ),
            KeyPath::root().key("targets").index(0).key("value_field"),
        ),
        (
            base(
                json!([{ "name": "t", "key_value": "a", "value_field": "value", "aggregate": "sum" }]),
                "key",
            ),
            KeyPath::root().key("targets").index(0).key("value_field"),
        ),
        (
            json!({ "group": ["nope"], "key_field": "key", "targets": one }),
            KeyPath::root().key("group").index(0),
        ),
    ];
    for (cfg, at) in cases {
        let err = collect(build(cfg).expect("builds"), people())
            .await
            .expect_err("fails");
        assert_eq!(err.location.path, Some(at), "{}", err.summary);
    }
}

/// Configs that can't run fail at build time, at the right key.
#[test]
fn bad_configs_fail_at_build() {
    let t = |extra: serde_json::Value| {
        let mut t = json!({ "name": "t", "key_value": "a", "value_field": "v" });
        t.as_object_mut()
            .expect("obj")
            .extend(extra.as_object().expect("obj").clone());
        t
    };
    let cfg = |group: serde_json::Value, key: &str, targets: serde_json::Value| json!({ "group": group, "key_field": key, "targets": targets });
    let at = |i: usize, k: &str| KeyPath::root().key("targets").index(i).key(k);
    let cases = [
        (
            cfg(json!([]), " ", json!([t(json!({}))])),
            KeyPath::root().key("key_field"),
        ),
        (
            cfg(json!([]), "k", json!([])),
            KeyPath::root().key("targets"),
        ),
        (
            cfg(json!(["a", "a"]), "k", json!([t(json!({}))])),
            KeyPath::root().key("group").index(1),
        ),
        (
            cfg(json!([]), "k", json!([t(json!({ "name": "" }))])),
            at(0, "name"),
        ),
        (cfg(json!(["t"]), "k", json!([t(json!({}))])), at(0, "name")),
        (
            cfg(json!([]), "k", json!([t(json!({})), t(json!({}))])),
            at(1, "name"),
        ),
        (
            cfg(json!([]), "k", json!([t(json!({ "value_field": "" }))])),
            at(0, "value_field"),
        ),
        (
            cfg(json!([]), "k", json!([t(json!({ "separator": "," }))])),
            at(0, "separator"),
        ),
        (
            cfg(json!([]), "k", json!([t(json!({ "scale": 2 }))])),
            at(0, "scale"),
        ),
        (
            cfg(
                json!([]),
                "k",
                json!([t(json!({ "type": "big_number", "scale": 99 }))]),
            ),
            at(0, "scale"),
        ),
        (
            cfg(
                json!([]),
                "k",
                json!([t(json!({ "format": { "mask": "%Y" } }))]),
            ),
            at(0, "format"),
        ),
    ];
    for (c, path) in cases {
        let err = build(c.clone())
            .err()
            .unwrap_or_else(|| panic!("{c} builds"));
        assert_eq!(err.location.path, Some(path), "{}", err.summary);
    }
    let mut no_memory = cfg(json!([]), "k", json!([t(json!({}))]));
    no_memory["memory_mb"] = json!(0);
    let err = build(no_memory).err().expect("fails");
    assert_eq!(err.location.path, Some(KeyPath::root().key("memory_mb")));
}

/// Every fold maps to its `group_by` op.
#[test]
fn folds_map_to_ops() {
    let pairs = [
        (Fold::First, Op::First),
        (Fold::Last, Op::Last),
        (Fold::Sum, Op::Sum),
        (Fold::Min, Op::Min),
        (Fold::Max, Op::Max),
        (Fold::Count, Op::Count),
        (Fold::Concat, Op::Concat),
    ];
    for (f, op) in pairs {
        assert_eq!(f.op(), op);
    }
    assert_eq!(default_memory_mb(), group_by::DEFAULT_MEMORY_MB);
}
