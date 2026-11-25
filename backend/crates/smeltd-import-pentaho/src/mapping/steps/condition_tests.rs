//! Unit tests of the condition converter.

use serde_json::json;

use super::*;

/// Converts the condition XML `body`.
fn conv(body: &str) -> Result<Cond, String> {
    let text = format!("<condition>{body}</condition>");
    let doc = crate::xml::parse("t", &text).expect("xml");
    convert(doc.root_element())
}

/// A leaf on `f` with `function` and the exact value `v` of type `t`.
fn leaf(f: &str, function: &str, v: &str, t: &str) -> String {
    format!(
        "<leftvalue>{f}</leftvalue><function>{function}</function>\
         <value><type>{t}</type><text>{v}</text><isnull>N</isnull></value>"
    )
}

/// The expression of a converted condition.
fn expr(body: &str) -> Value {
    match conv(body) {
        Ok(Cond::Expr(v)) => v,
        other => panic!("{other:?}"),
    }
}

/// Every comparison function maps to its op.
#[test]
fn comparisons() {
    for (f, op) in [
        ("=", "eq"),
        ("&lt;&gt;", "ne"),
        ("&lt;", "lt"),
        ("&lt;=", "le"),
        ("&gt;", "gt"),
        ("&gt;=", "ge"),
    ] {
        assert_eq!(
            expr(&leaf("a", f, "3", "Integer")),
            json!({ "field": "a", "op": op, "value": "3" }),
            "{f}"
        );
    }
    assert_eq!(
        expr("<leftvalue>a</leftvalue><function>=</function><rightvalue>b</rightvalue>"),
        json!({ "field": "a", "op": "eq", "other": "b" })
    );
}

/// Dates carry the source's value mask.
#[test]
fn date_value() {
    let v = expr(&leaf("d", "&gt;", "2024/01/02 00:00:00.000", "Date"));
    assert_eq!(v["format"]["mask"], "%Y/%m/%d %H:%M:%S.%3f");
}

/// Null tests and comparisons with an empty value.
#[test]
fn nulls() {
    assert_eq!(
        expr("<leftvalue>a</leftvalue><function>IS NULL</function>"),
        json!({ "field": "a", "op": "is_null" })
    );
    assert_eq!(
        expr("<leftvalue>a</leftvalue><function>IS NOT NULL</function>"),
        json!({ "field": "a", "op": "is_not_null" })
    );
    assert_eq!(
        expr("<leftvalue>a</leftvalue><function>=</function>"),
        json!({ "field": "a", "op": "is_null" })
    );
    assert_eq!(
        expr(
            "<leftvalue>a</leftvalue><function>&lt;&gt;</function><value><isnull>Y</isnull></value>"
        ),
        json!({ "field": "a", "op": "is_not_null" })
    );
    let e = conv("<leftvalue>a</leftvalue><function>&lt;</function>").expect_err("order");
    assert!(e.contains("empty value"), "{e}");
}

/// Text tests, regex anchoring, LIKE wildcards and IN lists.
#[test]
fn text_tests() {
    assert_eq!(
        expr(&leaf("a", "CONTAINS", "x", "String")),
        json!({ "field": "a", "op": "contains", "value": "x" })
    );
    assert_eq!(
        expr(&leaf("a", "STARTS WITH", "x", "String"))["op"],
        "starts_with"
    );
    assert_eq!(
        expr(&leaf("a", "ENDS WITH", "x", "String"))["op"],
        "ends_with"
    );
    assert_eq!(
        expr(&leaf("a", "REGEXP", "a|b", "String"))["value"],
        "^(?:a|b)$"
    );
    assert_eq!(
        expr(&leaf("a", "LIKE", "ab%c?", "String"))["value"],
        "^(?:ab.*c.)$"
    );
    assert_eq!(
        expr(&leaf("a", "IN LIST", "x;y\\;z;;é", "String")),
        json!({ "field": "a", "op": "in", "value": ["x", "y;z", "", "é"] })
    );
    let e = conv("<leftvalue>a</leftvalue><function>CONTAINS</function><rightvalue>b</rightvalue>")
        .expect_err("field");
    assert!(e.contains("another field"), "{e}");
    assert_eq!(
        conv("<leftvalue>a</leftvalue><function>LIKE</function>"),
        Ok(Cond::False)
    );
    let e = conv(&leaf("a", "SOUNDS LIKE", "x", "String")).expect_err("unknown");
    assert!(e.contains("SOUNDS LIKE"), "{e}");
}

/// TRUE, missing fields and negation fold to constants.
#[test]
fn constants() {
    assert_eq!(conv("<function>TRUE</function>"), Ok(Cond::True));
    assert_eq!(
        conv("<negated>Y</negated><function>TRUE</function>"),
        Ok(Cond::False)
    );
    assert_eq!(conv("<function>=</function>"), Ok(Cond::False));
    assert_eq!(conv(""), Ok(Cond::False));
    assert_eq!(
        expr("<negated>Y</negated><leftvalue>a</leftvalue><function>IS NULL</function>"),
        json!({ "not": { "field": "a", "op": "is_null" } })
    );
}

/// A sub-condition of a group.
fn sub(op: &str, body: &str) -> String {
    format!("<condition><operator>{op}</operator>{body}</condition>")
}

/// Left-to-right operators, flattening, negated groups and XOR.
#[test]
fn groups() {
    let a = "<leftvalue>a</leftvalue><function>IS NULL</function>";
    let b = "<leftvalue>b</leftvalue><function>IS NULL</function>";
    let c = "<leftvalue>c</leftvalue><function>IS NULL</function>";
    let (na, nb, nc) = (
        json!({ "field": "a", "op": "is_null" }),
        json!({ "field": "b", "op": "is_null" }),
        json!({ "field": "c", "op": "is_null" }),
    );
    let body = format!(
        "<conditions>{}{}{}</conditions>",
        sub("-", a),
        sub("OR", b),
        sub("AND", c)
    );
    assert_eq!(expr(&body), json!({ "all": [{ "any": [na, nb] }, nc] }));
    let body = format!(
        "<negated>Y</negated><conditions>{}{}{}</conditions>",
        sub("-", a),
        sub("AND NOT", b),
        sub("AND", c)
    );
    assert_eq!(
        expr(&body),
        json!({ "not": { "all": [na, { "not": nb }, nc] } })
    );
    let body = format!(
        "<conditions>{}{}{}</conditions>",
        sub("-", a),
        sub("OR NOT", b),
        sub("OR", c)
    );
    assert_eq!(expr(&body), json!({ "any": [na, { "not": nb }, nc] }));
    let body = format!("<conditions>{}{}</conditions>", sub("-", a), sub("XOR", b));
    assert_eq!(
        expr(&body),
        json!({ "any": [
            { "all": [na, { "not": nb }] },
            { "all": [{ "not": na }, nb] }
        ] })
    );
    // Double negation folds; constants fold out of groups.
    let body = format!(
        "<conditions>{}{}</conditions>",
        sub("-", "<function>TRUE</function>"),
        sub("AND NOT", &format!("<negated>Y</negated>{a}"))
    );
    assert_eq!(expr(&body), na);
    let body = format!(
        "<conditions>{}{}</conditions>",
        sub("-", "<function>TRUE</function>"),
        sub("OR", a)
    );
    assert_eq!(conv(&body), Ok(Cond::True));
    let body = format!(
        "<conditions>{}{}</conditions>",
        sub("-", a),
        sub("AND", "<negated>Y</negated><function>TRUE</function>")
    );
    assert_eq!(conv(&body), Ok(Cond::False));
    // A failing member fails the group.
    let body = format!(
        "<conditions>{}{}</conditions>",
        sub("-", a),
        sub("AND", "<leftvalue>a</leftvalue><function>?</function>")
    );
    assert!(conv(&body).is_err());
}

/// Every converted expression compiles in the engine.
#[test]
fn engine_accepts() {
    let body = format!(
        "<conditions>{}{}{}</conditions>",
        sub("-", &leaf("a", "IN LIST", "1;2", "Integer")),
        sub("XOR", &leaf("b", "LIKE", "x%", "String")),
        sub(
            "OR NOT",
            &leaf("d", "&gt;=", "2024/01/02 00:00:00.000", "Date")
        )
    );
    let v = expr(&body);
    let c: smeltd_engine::condition::Condition = serde_json::from_value(v).expect("parse");
    c.compile().expect("compile");
}
