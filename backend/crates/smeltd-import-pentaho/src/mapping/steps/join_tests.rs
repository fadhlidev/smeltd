//! Unit tests of the join converters.

use std::collections::BTreeMap;

use serde_json::json;

use super::*;

/// What a converter left in its context: config, named inputs, finding
/// messages and the reason it gave up.
fn run(
    f: fn(&mut Ctx<'_, '_>),
    body: &str,
) -> (Value, BTreeMap<String, String>, Vec<String>, Option<String>) {
    let text = format!("<step>{body}</step>");
    let doc = crate::xml::parse("t", &text).expect("xml");
    let mut c = Ctx::new(doc.root_element());
    f(&mut c);
    (
        serde_json::to_value(&c.config).expect("json"),
        c.inputs,
        c.findings.into_iter().map(|f| f.message).collect(),
        c.abandoned,
    )
}

/// Keys, join types and sides.
#[test]
fn merge_join_sides() {
    let (cfg, inputs, found, gone) = run(
        merge_join,
        "<join_type>LEFT OUTER</join_type><step1>A</step1><step2>B</step2>\
         <keys_1><key>id</key><key> k </key></keys_1><keys_2><key>aid</key><key>k</key></keys_2>",
    );
    assert!(gone.is_none());
    assert_eq!(
        cfg,
        json!({ "left_keys": ["id", "k"], "right_keys": ["aid", "k"], "join": "left" })
    );
    assert_eq!(inputs["A"], "left");
    assert_eq!(inputs["B"], "right");
    assert_eq!(found.len(), 1);
    for (raw, join) in [("RIGHT OUTER", Some("right")), ("full outer", Some("full"))] {
        let body = format!(
            "<join_type>{raw}</join_type><step1>A</step1><step2>B</step2>\
             <keys_1><key>id</key></keys_1><keys_2><key>id</key></keys_2>"
        );
        let (cfg, ..) = run(merge_join, &body);
        assert_eq!(cfg.get("join").and_then(Value::as_str), join, "{raw}");
    }
    let (cfg, ..) = run(
        merge_join,
        "<step1>A</step1><step2>B</step2><keys_1><key>id</key></keys_1><keys_2><key>id</key></keys_2>",
    );
    assert!(cfg.get("join").is_none());
}

/// Shapes with no counterpart give up.
#[test]
fn merge_join_gives_up() {
    let keys = "<keys_1><key>id</key></keys_1><keys_2><key>id</key></keys_2>";
    for (body, why) in [
        (String::new(), "same number"),
        (
            "<keys_1><key>a</key></keys_1><keys_2><key>a</key><key>b</key></keys_2>".into(),
            "same number",
        ),
        (keys.into(), "both steps"),
        (
            format!("<step1>A</step1><step2>A</step2>{keys}"),
            "same step",
        ),
        (
            format!("<step1>A</step1><step2>B</step2><join_type>CROSS</join_type>{keys}"),
            "\"CROSS\"",
        ),
    ] {
        let (_, _, _, gone) = run(merge_join, &body);
        assert!(gone.expect(why).contains(why), "{why}");
    }
}

/// Keys, renamed values, defaults and the lookup input.
#[test]
fn stream_lookup_fields() {
    let (cfg, inputs, found, gone) = run(
        stream_lookup,
        "<from>Customers</from><lookup>\
         <key><name>cid</name><field>id</field></key>\
         <key><name>region</name><field>region</field></key><key/>\
         <value><name>name</name><rename>customer</rename><default>?</default></value>\
         <value><name>segment</name><rename>segment</rename></value><value/>\
         </lookup>",
    );
    assert!(gone.is_none());
    assert_eq!(
        cfg,
        json!({
            "keys": [{ "name": "cid", "lookup": "id" }, { "name": "region" }],
            "values": [{ "field": "name", "name": "customer" }, { "field": "segment" }],
        })
    );
    assert_eq!(inputs["Customers"], "lookup");
    assert_eq!(found.len(), 2);
    assert!(found[0].contains("customer"), "{found:?}");
}

/// Missing source step, keys or values give up.
#[test]
fn stream_lookup_gives_up() {
    for (body, why) in [
        ("", "come from"),
        ("<from>S</from>", "no key fields"),
        (
            "<from>S</from><lookup><key><name>k</name></key></lookup>",
            "adds no fields",
        ),
    ] {
        let (_, _, _, gone) = run(stream_lookup, body);
        assert!(gone.expect(why).contains(why), "{why}");
    }
}
