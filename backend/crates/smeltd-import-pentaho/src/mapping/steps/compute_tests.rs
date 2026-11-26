//! Unit tests of the computing converters.

use serde_json::json;

use super::*;

/// What a converter left in its context: config, finding messages and the
/// reason it gave up.
fn run(f: fn(&mut Ctx<'_, '_>), body: &str) -> (Value, Vec<String>, Option<String>) {
    let text = format!("<step>{body}</step>");
    let doc = crate::xml::parse("t", &text).expect("xml");
    let mut c = Ctx::new(doc.root_element());
    f(&mut c);
    (
        serde_json::to_value(&c.config).expect("json"),
        c.findings.into_iter().map(|f| f.message).collect(),
        c.abandoned,
    )
}

/// Group fields and every aggregate kind with a counterpart.
#[test]
fn grouping_aggregates() {
    let (cfg, found, gone) = run(
        memory_group_by,
        "<group><field><name>k</name></field></group><fields>\
         <field><aggregate>s</aggregate><subject>v</subject><type>SUM</type></field>\
         <field><aggregate>n</aggregate><subject>v</subject><type>COUNT_ANY</type></field>\
         <field><aggregate>c</aggregate><subject>t</subject><type>CONCAT_STRING</type><valuefield>|</valuefield></field>\
         <field><aggregate>e</aggregate><subject>t</subject><type>CONCAT_STRING</type></field>\
         <field><aggregate>d</aggregate><subject>v</subject><type>STD_DEV</type></field>\
         <field><aggregate>f</aggregate><subject>v</subject><type>first_incl_null</type></field>\
         <field><subject>v</subject><type>SUM</type></field>\
         </fields><give_back_row>N</give_back_row><ignore_aggregate>Y</ignore_aggregate>",
    );
    assert!(gone.is_none());
    assert_eq!(
        cfg,
        json!({
            "group": ["k"],
            "aggregates": [
                { "name": "s", "op": "sum", "field": "v" },
                { "name": "n", "op": "count_rows" },
                { "name": "c", "op": "concat", "field": "t", "separator": "|" },
                { "name": "e", "op": "concat", "field": "t", "separator": "" },
                { "name": "d", "op": "std_dev", "field": "v" },
                { "name": "f", "op": "first", "field": "v" },
            ],
        })
    );
    assert_eq!(found.len(), 3, "{found:?}");
}

/// Every source code maps or gives up; counts give back one record.
#[test]
fn aggregate_codes() {
    for (raw, op) in [
        ("AVERAGE", "average"),
        ("MEDIAN", "median"),
        ("MIN", "min"),
        ("MAX", "max"),
        ("COUNT_ALL", "count"),
        ("COUNT_DISTINCT", "count_distinct"),
        ("CONCAT_COMMA", "concat"),
        ("FIRST", "first"),
        ("LAST", "last"),
        ("LAST_INCL_NULL", "last"),
        ("STD_DEV_SAMPLE", "std_dev"),
    ] {
        assert_eq!(aggregate(raw).map(|a| a.0), Some(op), "{raw}");
    }
    for raw in ["PERCENTILE", "CUM_SUM", "CUM_AVG", "-", ""] {
        assert_eq!(aggregate(raw), None, "{raw}");
    }
    let (cfg, found, _) = run(
        group_by,
        "<fields><field><aggregate>n</aggregate><subject>v</subject><type>COUNT_ALL</type></field></fields>",
    );
    assert!(cfg.get("group").is_none());
    assert!(found[0].contains("give_back_row"), "{found:?}");
}

/// Shapes with no counterpart give up.
#[test]
fn grouping_gives_up() {
    for (f, body, why) in [
        (
            group_by as fn(&mut Ctx<'_, '_>),
            "<all_rows>Y</all_rows>",
            "every record",
        ),
        (group_by, "<add_linenr>Y</add_linenr>", "numbers"),
        (memory_group_by, "", "no aggregates"),
        (
            memory_group_by,
            "<fields><field><aggregate>p</aggregate><subject>v</subject><type>PERCENTILE</type></field></fields>",
            "\"PERCENTILE\"",
        ),
        (
            memory_group_by,
            "<fields><field><aggregate>p</aggregate><type>SUM</type></field></fields>",
            "names no field",
        ),
    ] {
        let (_, _, gone) = run(f, body);
        assert!(gone.expect(why).contains(why), "{why}");
    }
}

/// Calculations with operands, rounding, swaps, removal and type notes.
#[test]
fn calculator_fields() {
    let (cfg, found, gone) = run(
        calculator,
        "<calculation><field_name>t</field_name><calc_type>MULTIPLY</calc_type><field_a>p</field_a><field_b>q</field_b><value_type>Number</value_type></calculation>\
         <calculation><field_name>r</field_name><calc_type>ROUND_1</calc_type><field_a>t</field_a><value_type>None</value_type><remove>Y</remove></calculation>\
         <calculation><field_name>d</field_name><calc_type>DATE_DIFF</calc_type><field_a>end</field_a><field_b>start</field_b></calculation>\
         <calculation><field_name>s</field_name><calc_type>SQUARE</calc_type><field_a>p</field_a></calculation>\
         <calculation><calc_type>ADD</calc_type></calculation>",
    );
    assert!(gone.is_none());
    assert_eq!(
        cfg,
        json!({ "fields": [
            { "name": "t", "op": "mul", "a": "p", "b": "q" },
            { "name": "r", "op": "round", "a": "t", "digits": 0, "remove": true },
            { "name": "d", "op": "days_between", "a": "start", "b": "end" },
            { "name": "s", "op": "mul", "a": "p", "b": "p" },
        ] })
    );
    assert_eq!(found.len(), 2, "{found:?}");
    let (_, found, _) = run(
        calculator,
        "<calculation><field_name>x</field_name><calc_type>COPY_FIELD</calc_type><field_a>p</field_a><conversion_mask>#</conversion_mask></calculation>",
    );
    assert!(found[0].contains("value_type"));
}

/// Every mapped code, and the reasons for giving up.
#[test]
fn calculation_codes() {
    for (raw, op) in [
        ("ADD", "add"),
        ("SUBTRACT", "sub"),
        ("DIVIDE", "div"),
        ("REMAINDER", "rem"),
        ("ADD_DAYS", "add_days"),
    ] {
        let c = calculation(raw, Some("a"), Some("b")).expect(raw);
        assert_eq!((c.op, c.b), (op, Some("b")), "{raw}");
    }
    for (raw, op) in [
        ("COPY_FIELD", "copy"),
        ("ROUND_STD_1", "round"),
        ("ABS", "abs"),
        ("YEAR_OF_DATE", "year"),
        ("MONTH_OF_DATE", "month"),
        ("DAY_OF_MONTH", "day"),
    ] {
        let c = calculation(raw, Some("a"), Some("b")).expect(raw);
        assert_eq!((c.op, c.b), (op, None), "{raw}");
    }
    assert!(
        calculation("CONSTANT", Some("1"), None)
            .expect_err("gives up")
            .contains("\"CONSTANT\"")
    );
    assert!(
        calculation("", Some("a"), None)
            .expect_err("gives up")
            .contains("no operation")
    );
    assert!(
        calculation("ABS", None, None)
            .expect_err("gives up")
            .contains("field A")
    );
    assert!(
        calculation("ADD", Some("a"), None)
            .expect_err("gives up")
            .contains("field B")
    );
    assert!(
        calculation("DATE_DIFF", Some("a"), None)
            .expect_err("gives up")
            .contains("field B")
    );
    let (_, _, gone) = run(
        calculator,
        "<calculation><field_name>x</field_name><calc_type>MD5</calc_type><field_a>p</field_a></calculation>",
    );
    assert!(
        gone.expect("md5")
            .starts_with("calculation \"x\" uses \"MD5\"")
    );
    let (_, _, gone) = run(calculator, "");
    assert!(gone.expect("none").contains("no fields"));
}
