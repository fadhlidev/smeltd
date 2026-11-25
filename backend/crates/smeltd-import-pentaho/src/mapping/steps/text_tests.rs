//! Unit tests of the value changing converters.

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

/// Per-field fill values with masks; other modes give up.
#[test]
fn if_null_fields() {
    let (cfg, found, gone) = run(
        if_null,
        "<selectFields>Y</selectFields><fields>\
         <field><name>a</name><value>%%X%%</value></field>\
         <field><name>d</name><value>01/02/2024</value><mask>dd/MM/yyyy</mask></field>\
         <field><name>e</name><set_empty_string>Y</set_empty_string></field>\
         <field><name>n</name></field><field/></fields>",
    );
    assert_eq!(
        cfg,
        json!({ "fields": [
            { "field": "a", "value": "${X}" },
            { "field": "d", "value": "01/02/2024", "format": { "mask": "%d/%m/%Y" } },
            { "field": "e", "value": "" },
        ] })
    );
    assert_eq!(found.len(), 1);
    assert!(gone.is_none());
    let (_, found, _) = run(
        if_null,
        "<selectFields>Y</selectFields><fields><field><name>d</name><value>x</value>\
         <mask>yyyy G</mask></field></fields>",
    );
    assert_eq!(found.len(), 1);
    let (_, _, gone) = run(if_null, "<selectValuesType>Y</selectValuesType>");
    assert!(gone.expect("type").contains("by field type"));
    let (_, _, gone) = run(if_null, "<replaceAllByValue>0</replaceAllByValue>");
    assert!(gone.expect("all").contains("every field"));
    let (_, _, gone) = run(if_null, "<selectFields>Y</selectFields>");
    assert!(gone.expect("none").contains("no fields"));
}

/// Values that become null; fields without one are reported.
#[test]
fn null_if_fields() {
    let (cfg, found, gone) = run(
        null_if,
        "<fields><field><name>a</name><value>N/A</value></field>\
         <field><name>b</name></field><field><value>x</value></field></fields>",
    );
    assert_eq!(cfg, json!({ "fields": [{ "field": "a", "value": "N/A" }] }));
    assert_eq!(found.len(), 1);
    assert!(gone.is_none());
    let (_, _, gone) = run(null_if, "");
    assert!(gone.expect("none").contains("no fields"));
}

/// Pairs, null mapping, duplicates, output field and default.
#[test]
fn value_mapper_pairs() {
    let (cfg, found, gone) = run(
        value_mapper,
        "<field_to_use>s</field_to_use><target_field>out</target_field>\
         <non_match_default>other</non_match_default><fields>\
         <field><source_value>M</source_value><target_value>male</target_value></field>\
         <field><source_value>M</source_value><target_value>man</target_value></field>\
         <field><source_value>X</source_value></field>\
         <field><target_value>none</target_value></field>\
         <field><target_value>again</target_value></field></fields>",
    );
    assert_eq!(
        cfg,
        json!({
            "field": "s",
            "out": "out",
            "default": "other",
            "null_to": "none",
            "map": [{ "from": "M", "to": "male" }, { "from": "X", "to": "" }],
        })
    );
    assert_eq!(found.len(), 1);
    assert!(gone.is_none());
    let (cfg, found, _) = run(
        value_mapper,
        "<field_to_use>s</field_to_use><target_field>s</target_field><fields>\
         <field><source_value>a</source_value><target_value>b</target_value></field></fields>",
    );
    assert_eq!(
        cfg,
        json!({ "field": "s", "map": [{ "from": "a", "to": "b" }] })
    );
    assert!(found.is_empty());
    let (_, found, _) = run(
        value_mapper,
        "<field_to_use>s</field_to_use><target_field>t</target_field><fields>\
         <field><source_value>a</source_value><target_value>b</target_value></field></fields>",
    );
    assert_eq!(found.len(), 1);
    let (_, _, gone) = run(value_mapper, "<field_to_use>s</field_to_use>");
    assert!(gone.expect("pairs").contains("no value pairs"));
    let (_, _, gone) = run(value_mapper, "");
    assert!(gone.expect("field").contains("no field"));
}

/// Every operation, title case winning over case, and unsupported ones.
#[test]
fn string_operations_fields() {
    let (cfg, found, gone) = run(
        string_operations,
        "<fields>\
         <field><in_stream_name>a</in_stream_name><out_stream_name>b</out_stream_name>\
         <trim_type>both</trim_type><lower_upper>upper</lower_upper><init_cap>yes</init_cap>\
         <digits>digits_only</digits><padding_type>left</padding_type><pad_char>0</pad_char>\
         <pad_len>6</pad_len></field>\
         <field><in_stream_name>c</in_stream_name><out_stream_name>c</out_stream_name>\
         <lower_upper>lower</lower_upper><digits>remove_digits</digits>\
         <padding_type>right</padding_type><pad_len>${N}</pad_len>\
         <mask_xml>escapexml</mask_xml><remove_special_characters>cr</remove_special_characters></field>\
         <field><in_stream_name>d</in_stream_name><out_stream_name>e</out_stream_name>\
         <trim_type>none</trim_type><digits>none</digits></field>\
         <field><out_stream_name>z</out_stream_name></field>\
         </fields>",
    );
    assert_eq!(
        cfg,
        json!({ "fields": [
            { "field": "a", "out": "b", "trim": "both", "case": "title", "digits": "only",
              "pad": { "length": 6, "with": "0", "side": "left" } },
            { "field": "c", "case": "lower", "digits": "remove" },
        ] })
    );
    assert_eq!(found.len(), 4, "{found:?}");
    assert!(gone.is_none());
    let (_, _, gone) = run(string_operations, "<fields/>");
    assert!(gone.expect("none").contains("no fields"));
}

/// Rules grouped per field and output, flags, and literal replacements.
#[test]
fn replace_in_string_rules() {
    let (cfg, found, gone) = run(
        replace_in_string,
        "<fields>\
         <field><in_stream_name>a</in_stream_name><replace_string>St.</replace_string>\
         <replace_by_string>Street</replace_by_string><case_sensitive>Y</case_sensitive></field>\
         <field><in_stream_name>a</in_stream_name><replace_string>x</replace_string>\
         <replace_by_string>a\\$1 $0 ${V}</replace_by_string><whole_word>yes</whole_word></field>\
         <field><in_stream_name>a</in_stream_name><out_stream_name>b</out_stream_name>\
         <use_regex>Y</use_regex><replace_string>(\\d+)</replace_string>\
         <replace_by_string>$1</replace_by_string><case_sensitive>true</case_sensitive></field>\
         <field><in_stream_name>c</in_stream_name><replace_string>q</replace_string>\
         <replace_by_string>z</replace_by_string><set_empty_string>Y</set_empty_string>\
         <case_sensitive>Y</case_sensitive></field>\
         <field><in_stream_name>c</in_stream_name></field><field/>\
         </fields>",
    );
    assert_eq!(
        cfg,
        json!({ "fields": [
            { "field": "a", "rules": [
                { "search": "St.", "with": "Street" },
                { "search": "x", "with": "a$1 $0 ${V}", "whole_word": true, "ignore_case": true },
            ] },
            { "field": "a", "out": "b", "rules": [
                { "search": "(\\d+)", "with": "$1", "regex": true },
            ] },
            { "field": "c", "rules": [{ "search": "q", "with": "" }] },
        ] })
    );
    assert_eq!(found.len(), 1, "{found:?}");
    assert!(gone.is_none());
    let (_, _, gone) = run(
        replace_in_string,
        "<fields><field><in_stream_name>a</in_stream_name>\
         <replace_field_by_string>f</replace_field_by_string></field></fields>",
    );
    assert!(gone.expect("field").contains("another field"));
    let (_, _, gone) = run(replace_in_string, "<fields/>");
    assert!(gone.expect("none").contains("nothing"));
}
