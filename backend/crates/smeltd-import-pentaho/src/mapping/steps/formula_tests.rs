//! Unit tests of the formula converter.

use serde_json::json;

use super::*;

/// What the converter left in its context: config, finding messages and
/// the reason it gave up.
fn run(body: &str) -> (Value, Vec<String>, Option<String>) {
    let text = format!("<step>{body}</step>");
    let doc = crate::xml::parse("t", &text).expect("xml");
    let mut c = Ctx::new(doc.root_element());
    formula(&mut c);
    (
        serde_json::to_value(&c.config).expect("json"),
        c.findings.into_iter().map(|f| f.message).collect(),
        c.abandoned,
    )
}

/// Operators, literals and references.
#[test]
fn operators() {
    for (src, out) in [
        ("[a]+[b]*2", r#"("a" + ("b" * 2))"#),
        ("([a]+[b])*2", r#"(("a" + "b") * 2)"#),
        ("[a]-[b]", r#"("a" - "b")"#),
        ("[a]/[b]", r#"(CAST("a" AS DOUBLE) / "b")"#),
        ("[a]^2", r#"power("a", 2)"#),
        ("-[a]", r#"(-"a")"#),
        ("+[a]", r#""a""#),
        ("[a]%", r#"("a" / 100.0)"#),
        ("[My Field]&\"x'y\"", r#"concat("My Field", 'x''y')"#),
        ("[a.b]=1.5", r#"("a.b" = 1.5)"#),
        ("[a]<>TRUE()", r#"("a" <> TRUE)"#),
        ("[a]<1", r#"("a" < 1)"#),
        ("[a]>1", r#"("a" > 1)"#),
        ("[a]<=1", r#"("a" <= 1)"#),
        ("=[a]>=1", r#"("a" >= 1)"#),
        ("[q\"]", r#""q""""#),
    ] {
        assert_eq!(to_sql(src).as_deref(), Ok(out), "{src}");
    }
}

/// Every translated function.
#[test]
fn functions() {
    for (src, out) in [
        (
            "IF([a]>1;\"y\";\"n\")",
            r#"(CASE WHEN ("a" > 1) THEN 'y' ELSE 'n' END)"#,
        ),
        ("AND([a];[b];[c])", r#"("a" AND "b" AND "c")"#),
        ("or([a];[b])", r#"("a" OR "b")"#),
        ("NOT([a])", r#"(NOT "a")"#),
        ("ISBLANK([a])", r#"("a" IS NULL)"#),
        ("INT([a])", r#"floor("a")"#),
        ("MOD([a];3)", r#"((("a" % 3) + 3) % 3)"#),
        ("ROUND([a])", r#"round("a")"#),
        ("ROUND([a];2)", r#"round("a", 2)"#),
        ("ABS([a])", r#"abs("a")"#),
        ("UPPER([a])", r#"upper("a")"#),
        ("LOWER([a])", r#"lower("a")"#),
        ("LEN([a])", r#"character_length("a")"#),
        ("LEFT([a])", r#"left("a", 1)"#),
        ("LEFT([a];2)", r#"left("a", 2)"#),
        ("RIGHT([a])", r#"right("a", 1)"#),
        ("RIGHT([a];2)", r#"right("a", 2)"#),
        ("MID([a];2;3)", r#"substr("a", 2, 3)"#),
        ("CONCATENATE([a];\"-\";[b])", r#"concat("a", '-', "b")"#),
        ("TODAY()", "current_date()"),
        ("NOW()", "now()"),
        ("FALSE()", "FALSE"),
    ] {
        assert_eq!(to_sql(src).as_deref(), Ok(out), "{src}");
    }
}

/// What has no translation says why.
#[test]
fn untranslatable() {
    for (src, why) in [
        ("[a", "doesn't parse"),
        ("A1+1", "not a [field] reference"),
        ("[[a]]", "not a [field] reference"),
        (
            "VLOOKUP([a];[b];2)",
            "calls VLOOKUP, which has no counterpart",
        ),
        ("IF([a])", "calls IF with 1 argument."),
        ("MID([a];1)", "calls MID with 2 arguments."),
        ("[a]:[b]", "operator"),
        ("{1;2}", "expression form"),
        ("#N/A", "has no counterpart"),
    ] {
        let err = to_sql(src).expect_err(src);
        assert!(err.contains(why), "{src}: {err}");
    }
}

/// Fields with types, scales, escaped references; replaced fields and
/// bad formulas give up.
#[test]
fn formula_fields() {
    let (cfg, found, gone) = run(
        "<formula><field_name>t</field_name><formula_string>[p]*[q]</formula_string>\
         <value_type>Number</value_type><replace_field/></formula>\
         <formula><field_name>b</field_name><formula_string>[p]</formula_string>\
         <value_type>BigNumber</value_type><value_precision>2</value_precision></formula>\
         <formula><field_name>s</field_name><formula_string>\"${X}\"</formula_string>\
         <value_type>None</value_type></formula>\
         <formula><field_name>o</field_name><formula_string>1</formula_string>\
         <value_type>Odd</value_type></formula>\
         <formula><formula_string>1</formula_string></formula>",
    );
    assert!(gone.is_none());
    assert_eq!(
        cfg,
        json!({ "fields": [
            { "name": "t", "expression": "(\"p\" * \"q\")", "type": "number" },
            { "name": "b", "expression": "\"p\"", "type": "big_number", "scale": 2 },
            { "name": "s", "expression": "'$${X}'" },
            { "name": "o", "expression": "1" },
        ] })
    );
    assert_eq!(found.len(), 1);
    for (body, why) in [
        ("", "no fields"),
        (
            "<formula><field_name>a</field_name><formula_string>1</formula_string><replace_field>a</replace_field></formula>",
            "replaces field \"a\"",
        ),
        ("<formula><field_name>a</field_name></formula>", "is empty"),
        (
            "<formula><field_name>a</field_name><formula_string>FOO()</formula_string></formula>",
            "formula \"a\" calls FOO",
        ),
    ] {
        let (_, _, gone) = run(body);
        assert!(gone.expect(why).contains(why), "{why}");
    }
}
