//! Tests of conditions: compile checks, binding errors and batch results.

use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, BooleanArray, Date32Array, Decimal128Array, Float64Array, Int32Array,
    Int64Array, LargeStringArray, RecordBatch, StringArray, StringViewArray,
};
use arrow_schema::{DataType, Field, Schema};
use proptest::prelude::*;
use serde_json::json;
use smeltd_core::{Diagnostic, ValueType};

use super::*;
use crate::types::{self, TYPE_KEY};

/// Batch: `name` text, `age` integer, `score` number, `day` date (days since
/// 1970), `tag` JSON text. Row 2 is all null.
fn people() -> RecordBatch {
    let json = Field::new("tag", DataType::Utf8, true).with_metadata(
        std::collections::HashMap::from([(TYPE_KEY.to_owned(), "json".to_owned())]),
    );
    let schema = Schema::new(vec![
        Field::new("name", DataType::Utf8, true),
        Field::new("age", DataType::Int64, true),
        Field::new("score", DataType::Float64, true),
        Field::new("day", DataType::Date32, true),
        json,
        Field::new("limit", DataType::Int64, true),
    ]);
    let cols: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from(vec![
            Some("Ann"),
            Some("bob"),
            None,
            Some("Cy"),
        ])),
        Arc::new(Int64Array::from(vec![Some(30), Some(17), None, Some(18)])),
        Arc::new(Float64Array::from(vec![
            Some(1.5),
            Some(2.0),
            None,
            Some(-1.0),
        ])),
        Arc::new(Date32Array::from(vec![
            Some(19_723),
            Some(0),
            None,
            Some(19_724),
        ])),
        Arc::new(StringArray::from(vec![
            Some("1"),
            Some("{}"),
            None,
            Some("[]"),
        ])),
        Arc::new(Int64Array::from(vec![
            Some(20),
            Some(20),
            Some(5),
            Some(18),
        ])),
    ];
    RecordBatch::try_new(Arc::new(schema), cols).expect("batch")
}

/// Compiles `c` and binds it to `batch`.
fn matcher(c: serde_json::Value, batch: &RecordBatch) -> Result<Matcher, Diagnostic> {
    let c: Condition = serde_json::from_value(c).expect("condition shape");
    c.compile()?.bind(&batch.schema())
}

/// Rows of `people()` where `c` holds.
fn rows(c: serde_json::Value) -> Vec<bool> {
    let b = people();
    let mask = matcher(c, &b).expect("binds").mask(&b).expect("mask");
    assert_eq!(mask.null_count(), 0, "masks have no nulls");
    mask.iter().map(|v| v.expect("not null")).collect()
}

/// `(summary, path)` of a compile or bind failure on `people()`.
fn problem(c: serde_json::Value) -> (String, String) {
    let d = matcher(c, &people()).expect_err("fails");
    let path = d.location.path.map(|p| p.to_string()).unwrap_or_default();
    (d.summary, path)
}

/// Comparisons with a value, read in the field's type.
#[test]
fn compares_with_values() {
    let f = |op: &str, v: serde_json::Value| rows(json!({ "field": "age", "op": op, "value": v }));
    assert_eq!(f("eq", json!(18)), [false, false, false, true]);
    assert_eq!(f("ne", json!(18)), [true, true, false, false]);
    assert_eq!(f("lt", json!(18)), [false, true, false, false]);
    assert_eq!(f("le", json!("18")), [false, true, false, true]);
    assert_eq!(f("gt", json!(18)), [true, false, false, false]);
    assert_eq!(f("ge", json!(18)), [true, false, false, true]);
    assert_eq!(
        rows(json!({ "field": "score", "op": "gt", "value": 1.5 })),
        [false, true, false, false]
    );
    assert_eq!(
        rows(
            json!({ "field": "day", "op": "ge", "value": "01/01/2024", "format": { "mask": "%d/%m/%Y" } })
        ),
        [true, false, false, true]
    );
    assert_eq!(
        rows(json!({ "field": "name", "op": "eq", "value": "Ann" })),
        [true, false, false, false]
    );
    assert_eq!(
        rows(json!({ "field": "tag", "op": "eq", "value": "{}" })),
        [false, true, false, false],
        "JSON fields compare as text"
    );
}

/// Comparison with another field of the same record.
#[test]
fn compares_with_other_field() {
    assert_eq!(
        rows(json!({ "field": "age", "op": "lt", "other": "limit" })),
        [false, true, false, false]
    );
    assert_eq!(
        rows(json!({ "field": "age", "op": "eq", "other": "limit" })),
        [false, false, false, true]
    );
}

/// `in`, null tests and text tests.
#[test]
fn lists_nulls_and_text() {
    assert_eq!(
        rows(json!({ "field": "age", "op": "in", "value": [17, "30"] })),
        [true, true, false, false]
    );
    assert_eq!(
        rows(json!({ "field": "name", "op": "is_null" })),
        [false, false, true, false]
    );
    assert_eq!(
        rows(json!({ "field": "name", "op": "is_not_null" })),
        [true, true, false, true]
    );
    let t = |op: &str, v: &str| rows(json!({ "field": "name", "op": op, "value": v }));
    assert_eq!(t("contains", "o"), [false, true, false, false]);
    assert_eq!(t("starts_with", "A"), [true, false, false, false]);
    assert_eq!(t("ends_with", "y"), [false, false, false, true]);
    assert_eq!(t("matches", "^[A-Z]"), [true, false, false, true]);
    assert_eq!(t("matches", "(?i)^b"), [false, true, false, false]);
}

/// Groups combine; unknown (null) never counts as true, also under `not`.
#[test]
fn groups_and_unknown() {
    let adult = json!({ "field": "age", "op": "ge", "value": 18 });
    let named_c = json!({ "field": "name", "op": "starts_with", "value": "C" });
    assert_eq!(
        rows(json!({ "all": [adult, named_c] })),
        [false, false, false, true]
    );
    assert_eq!(
        rows(json!({ "any": [adult, named_c] })),
        [true, false, false, true]
    );
    assert_eq!(rows(json!({ "not": adult })), [false, true, false, false]);
    assert_eq!(
        rows(json!({ "any": [{ "not": adult }, { "field": "age", "op": "is_null" }] })),
        [false, true, true, false]
    );
}

/// Narrow and other text column types bind to their own Arrow types.
#[test]
fn other_arrow_types() {
    let schema = Schema::new(vec![
        Field::new("i", DataType::Int32, true),
        Field::new("l", DataType::LargeUtf8, true),
        Field::new("v", DataType::Utf8View, true),
        types::field("d", ValueType::BigNumber, Some(2)),
    ]);
    let cols: Vec<ArrayRef> = vec![
        Arc::new(Int32Array::from(vec![1, 5])),
        Arc::new(LargeStringArray::from(vec!["ab", "cd"])),
        Arc::new(StringViewArray::from(vec!["ab", "cd"])),
        Arc::new(
            Decimal128Array::from(vec![150, 250])
                .with_precision_and_scale(types::DECIMAL_PRECISION, 2)
                .expect("decimal"),
        ),
    ];
    let b = RecordBatch::try_new(Arc::new(schema), cols).expect("batch");
    let run = |c| -> Vec<bool> {
        let m = matcher(c, &b).expect("binds");
        assert!(m.fits(&b.schema()));
        m.mask(&b)
            .expect("mask")
            .iter()
            .map(Option::unwrap_or_default)
            .collect()
    };
    assert_eq!(
        run(json!({ "field": "i", "op": "gt", "value": 2 })),
        [false, true]
    );
    assert_eq!(
        run(json!({ "field": "l", "op": "matches", "value": "c" })),
        [false, true]
    );
    assert_eq!(
        run(json!({ "field": "v", "op": "matches", "value": "a" })),
        [true, false]
    );
    assert_eq!(
        run(json!({ "field": "l", "op": "contains", "value": "d" })),
        [false, true]
    );
    assert_eq!(
        run(json!({ "field": "d", "op": "ge", "value": "2.00" })),
        [false, true]
    );
    let (summary, path) = {
        let d = matcher(
            json!({ "field": "i", "op": "eq", "value": 3_000_000_000_i64 }),
            &b,
        )
        .expect_err("too big for Int32");
        (
            d.summary,
            d.location.path.map(|p| p.to_string()).unwrap_or_default(),
        )
    };
    assert_eq!(summary, "The value doesn't fit the field's type.");
    assert_eq!(path, "value");
}

/// Shape problems are found while compiling, with the key at fault.
#[test]
fn compile_errors() {
    let cases = [
        (
            json!({}),
            "A condition needs one of \"all\", \"any\", \"not\" or \"field\".",
            ".",
        ),
        (
            json!({ "all": [], "field": "a" }),
            "A condition can use only one of \"all\", \"any\", \"not\" or \"field\", but \"all\" and \"field\" are both set.",
            "field",
        ),
        (
            json!({ "any": [] }),
            "\"any\" needs at least one condition.",
            "any",
        ),
        (
            json!({ "all": [{ "field": "age" }] }),
            "A condition on a field needs \"op\", e.g. op: eq.",
            "all[0].op",
        ),
        (
            json!({ "not": { "field": "age", "op": "eq", "value": 1 }, "op": "eq" }),
            "\"op\" belongs next to \"field\", not in an \"all\", \"any\" or \"not\" condition.",
            "op",
        ),
        (
            json!({ "not": { "field": "" } }),
            "\"field\" needs a field name.",
            "not.field",
        ),
        (
            json!({ "field": "age", "op": "is_null", "value": 1 }),
            "\"is_null\" takes no \"value\". Remove it.",
            "value",
        ),
        (
            json!({ "field": "age", "op": "eq" }),
            "\"eq\" needs a \"value\" (or \"other\" for another field).",
            "value",
        ),
        (
            json!({ "field": "age", "op": "eq", "value": 1, "other": "limit" }),
            "Use either \"value\" or \"other\", not both.",
            "other",
        ),
        (
            json!({ "field": "age", "op": "eq", "other": "" }),
            "\"other\" needs a field name.",
            "other",
        ),
        (
            json!({ "field": "age", "op": "eq", "value": null }),
            "\"eq\" needs a \"value\" (or \"other\" for another field).",
            "value",
        ),
        (
            json!({ "field": "age", "op": "eq", "value": [1] }),
            "\"value\" must be a single value here, not a list or mapping.",
            "value",
        ),
        (
            json!({ "field": "age", "op": "in", "value": 1 }),
            "\"in\" needs a list of values, e.g. value: [a, b].",
            "value",
        ),
        (
            json!({ "field": "age", "op": "in", "value": [1, null] }),
            "A comparison with an empty value is never true. Use op: is_null instead.",
            "value[1]",
        ),
        (
            json!({ "field": "age", "op": "in", "other": "limit" }),
            "\"in\" takes a list in \"value\", not \"other\".",
            "other",
        ),
        (
            json!({ "field": "name", "op": "contains", "other": "tag" }),
            "\"contains\" compares with a fixed text in \"value\", not \"other\".",
            "other",
        ),
        (
            json!({ "field": "name", "op": "starts_with", "value": 1 }),
            "\"starts_with\" needs a text \"value\".",
            "value",
        ),
        (
            json!({ "field": "name", "op": "matches", "value": "(" }),
            "\"(\" is not a valid regular expression.",
            "value",
        ),
    ];
    for (c, summary, path) in cases {
        assert_eq!(
            problem(c.clone()),
            (summary.to_owned(), path.to_owned()),
            "{c}"
        );
    }
}

/// `value: null` on its own is caught as an empty value, not a missing one.
#[test]
fn explicit_null_value() {
    let c = Condition {
        field: Some("age".into()),
        op: Some(Op::Eq),
        value: Some(serde_json::Value::Null),
        ..Condition::default()
    };
    let d = c.compile().expect_err("null");
    assert_eq!(
        d.summary,
        "A comparison with an empty value is never true. Use op: is_null instead."
    );
}

/// Problems that need the incoming fields are found while binding.
#[test]
fn bind_errors() {
    assert_eq!(
        problem(json!({ "all": [{ "field": "agee", "op": "is_null" }] })),
        (
            "The records have no field \"agee\". Did you mean \"age\"?".into(),
            "all[0].field".into()
        )
    );
    assert_eq!(
        problem(json!({ "field": "age", "op": "lt", "other": "nme" })).1,
        "other"
    );
    assert_eq!(
        problem(json!({ "field": "age", "op": "lt", "other": "name" })),
        (
            "\"age\" and \"name\" hold different types, so they can't be compared.".into(),
            "other".into()
        )
    );
    assert_eq!(
        problem(json!({ "field": "age", "op": "eq", "value": "x" })),
        ("\"x\" is not a whole number.".into(), "value".into())
    );
    assert_eq!(
        problem(json!({ "field": "age", "op": "in", "value": [1, "y"] })),
        ("\"y\" is not a whole number.".into(), "value[1]".into())
    );
    assert_eq!(
        problem(json!({ "field": "day", "op": "eq", "value": "x", "format": { "mask": "%Q" } })).1,
        "value.format.mask"
    );
    assert_eq!(
        problem(json!({ "field": "age", "op": "contains", "value": "1" })),
        (
            "Field \"age\" holds a whole number, but this test works on text.".into(),
            "op".into()
        )
    );
    assert_eq!(
        problem(json!({ "field": "age", "op": "matches", "value": "1" })).1,
        "op"
    );
}

/// Fields of a type conditions don't know can't be compared with a value.
#[test]
fn unknown_arrow_type() {
    let schema = Schema::new(vec![Field::new("n", DataType::Null, true)]);
    let b = RecordBatch::new_empty(Arc::new(schema));
    let d = matcher(json!({ "field": "n", "op": "eq", "value": 1 }), &b).expect_err("null type");
    assert_eq!(
        d.summary,
        "Field \"n\" holds values that can't be compared."
    );
    let m = matcher(json!({ "field": "n", "op": "is_null" }), &b).expect("binds");
    assert_eq!(m.mask(&b).expect("mask").len(), 0);
}

/// A matcher refuses batches without the bound fields instead of panicking.
#[test]
fn mask_errors_on_other_batch() {
    let m = matcher(
        json!({ "field": "age", "op": "eq", "other": "limit" }),
        &people(),
    )
    .expect("binds");
    let col: ArrayRef = Arc::new(StringArray::from(vec!["x"]));
    let other = RecordBatch::try_from_iter([("age", col.clone()), ("limit", col)]).expect("batch");
    assert!(!m.fits(&other.schema()));
    let d = m.mask(&other).expect_err("wrong batch");
    assert_eq!(d.summary, "The condition could not be checked.");
    // Same field names, different types: refused too, never mis-read.
    let col: ArrayRef = Arc::new(StringArray::from(vec!["x"; 4]));
    let same_names = RecordBatch::try_from_iter(
        people()
            .schema()
            .fields()
            .iter()
            .map(|f| (f.name().clone(), col.clone())),
    )
    .expect("batch");
    assert!(m.mask(&same_names).is_err());
}

/// Every op has its YAML name.
#[test]
fn op_names() {
    for op in [
        Op::Eq,
        Op::Ne,
        Op::Lt,
        Op::Le,
        Op::Gt,
        Op::Ge,
        Op::In,
        Op::IsNull,
        Op::IsNotNull,
        Op::Contains,
        Op::StartsWith,
        Op::EndsWith,
        Op::Matches,
    ] {
        let back: Op = serde_json::from_value(json!(op.name())).expect("name parses");
        assert_eq!(back, op);
    }
}

/// Rust comparison an op should agree with.
type Compare = fn(&i64, &i64) -> bool;

proptest! {
    /// Integer comparisons agree with Rust's own, and `not` is the exact
    /// complement on non-null values.
    #[test]
    fn integer_ops_match_rust(values in prop::collection::vec(any::<i64>(), 1..64), pivot in any::<i64>()) {
        let col: ArrayRef = Arc::new(Int64Array::from(values.clone()));
        let b = RecordBatch::try_from_iter([("n", col)]).expect("batch");
        let ops: [(&str, Compare); 6] = [
            ("eq", |a, b| a == b),
            ("ne", |a, b| a != b),
            ("lt", |a, b| a < b),
            ("le", |a, b| a <= b),
            ("gt", |a, b| a > b),
            ("ge", |a, b| a >= b),
        ];
        for (op, f) in ops {
            let leaf = json!({ "field": "n", "op": op, "value": pivot });
            let got = matcher(leaf.clone(), &b).expect("binds").mask(&b).expect("mask");
            let want: BooleanArray = values.iter().map(|v| Some(f(v, &pivot))).collect();
            prop_assert_eq!(&got, &want);
            let inverse = matcher(json!({ "not": leaf }), &b).expect("binds").mask(&b).expect("mask");
            let flipped: BooleanArray = values.iter().map(|v| Some(!f(v, &pivot))).collect();
            prop_assert_eq!(inverse, flipped);
        }
    }
}
