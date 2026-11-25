//! Unit tests of the node converters.

use serde_json::json;

use super::*;
use crate::report::Code;

/// Runs `f` on the step element `xml` and returns the context.
fn run(f: super::super::Convert, body: &str) -> (Value, Vec<(Code, String)>) {
    let text = format!("<step>{body}</step>");
    let doc = crate::xml::parse("t", &text).expect("xml");
    let mut c = Ctx::new(doc.root_element());
    f(&mut c);
    let findings = c
        .findings
        .iter()
        .map(|f| (f.code, f.message.clone()))
        .collect();
    (serde_json::to_value(&c.config).expect("json"), findings)
}

/// `dummy` has no settings.
#[test]
fn dummy_is_empty() {
    assert_eq!(run(dummy, "<x>1</x>"), (json!({}), vec![]));
}

/// Count, typed fields, values, empty strings, nulls and formats.
#[test]
fn generate_records_fields() {
    let (cfg, found) = run(
        generate_records,
        "<limit>5</limit><fields>\
         <field><name>a</name><type>String</type><nullif>x ${V}</nullif></field>\
         <field><name>n</name><type>Integer</type><nullif>3</nullif><format>#</format></field>\
         <field><name>d</name><type>Date</type><nullif>01/02/2024</nullif><format>dd/MM/yyyy</format></field>\
         <field><name>e</name><set_empty_string>Y</set_empty_string></field>\
         <field><name>z</name><type>Number</type></field>\
         <field><type>String</type></field>\
         </fields>",
    );
    assert!(found.is_empty(), "{found:?}");
    assert_eq!(
        cfg,
        json!({
            "limit": 5,
            "fields": [
                { "name": "a", "value": "x ${V}" },
                { "name": "n", "type": "integer", "value": "3", "format": { "mask": "#" } },
                { "name": "d", "type": "date", "value": "01/02/2024", "format": { "mask": "%d/%m/%Y" } },
                { "name": "e", "value": "" },
                { "name": "z", "type": "number" },
            ]
        })
    );
}

/// A variable count stays a reference; a missing one becomes 10 with a note;
/// unknown types and endless mode are reported.
#[test]
fn generate_records_edge_cases() {
    let (cfg, found) = run(generate_records, "<limit>${ROWS}</limit>");
    assert_eq!(cfg, json!({ "limit": "${ROWS}" }));
    assert!(found.is_empty());
    let (cfg, found) = run(
        generate_records,
        "<never_ending>Y</never_ending><fields><field><name>s</name><type>Serializable</type></field></fields>",
    );
    assert_eq!(cfg, json!({ "limit": 10, "fields": [{ "name": "s" }] }));
    let codes: Vec<Code> = found.iter().map(|f| f.0).collect();
    assert_eq!(
        codes,
        [
            Code::ChangedSetting,
            Code::DroppedSetting,
            Code::ChangedSetting
        ]
    );
    assert!(found[2].1.contains("Serializable"), "{found:?}");
    let (cfg, found) = run(generate_records, "<limit>lots</limit>");
    assert_eq!(cfg, json!({ "limit": 10 }));
    assert_eq!(found.len(), 2);
}

/// Levels map to the closest one; extras are reported.
#[test]
fn write_to_log_levels() {
    for (raw, level) in [
        ("", "info"),
        ("<loglevel>log_level_basic</loglevel>", "info"),
        ("<loglevel>log_level_minimal</loglevel>", "info"),
        ("<loglevel>log_level_error</loglevel>", "error"),
        ("<loglevel>log_level_detailed</loglevel>", "debug"),
        ("<loglevel>log_level_debug</loglevel>", "debug"),
        ("<loglevel>log_level_rowlevel</loglevel>", "debug"),
    ] {
        let (cfg, found) = run(write_to_log, raw);
        assert_eq!(cfg, json!({ "level": level }), "{raw}");
        assert!(found.is_empty(), "{raw}");
    }
    let (cfg, found) = run(
        write_to_log,
        "<loglevel>log_level_nothing</loglevel><logmessage>hi</logmessage>\
         <limitRows>Y</limitRows><fields><field><name>a</name></field></fields>",
    );
    assert_eq!(cfg, json!({ "level": "error" }));
    let codes: Vec<Code> = found.iter().map(|f| f.0).collect();
    assert_eq!(
        codes,
        [
            Code::ChangedSetting,
            Code::DroppedSetting,
            Code::DroppedSetting,
            Code::DroppedSetting
        ]
    );
    let (_, found) = run(write_to_log, "<fields></fields>");
    assert!(found.is_empty());
}
