//! Unit tests of the key field converters.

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

/// Keys with direction and null placement; extras reported.
#[test]
fn sort_keys() {
    let (cfg, found, gone) = run(
        sort,
        "<directory>%%java.io.tmpdir%%</directory><fields>\
         <field><name>a</name><ascending>Y</ascending><case_sensitive>N</case_sensitive></field>\
         <field><name>b</name><ascending>N</ascending><collator_enabled>Y</collator_enabled></field>\
         <field><name>c</name></field><field/></fields>",
    );
    assert_eq!(
        cfg,
        json!({ "fields": [
            { "name": "a", "nulls": "first" },
            { "name": "b", "order": "descending" },
            { "name": "c", "nulls": "first" },
        ] })
    );
    assert_eq!(found.len(), 2);
    assert!(gone.is_none());
    let (cfg, _, _) = run(
        sort,
        "<directory>/data/tmp</directory><fields><field><name>a</name></field></fields>",
    );
    assert_eq!(cfg["temp_folder"], "/data/tmp");
    let (_, _, gone) = run(sort, "<unique_rows>Y</unique_rows>");
    assert!(gone.expect("unique").contains("duplicate"));
    let (_, _, gone) = run(sort, "<fields/>");
    assert!(gone.expect("keys").contains("no sort keys"));
}

/// Keys, count field, rejects and case handling.
#[test]
fn unique_rows() {
    let (cfg, found, _) = run(
        unique_rows_sorted,
        "<count_rows>Y</count_rows><count_field>n</count_field>\
         <reject_duplicate_row>Y</reject_duplicate_row><error_description>dup</error_description>\
         <fields><field><name>a</name><case_insensitive>N</case_insensitive></field></fields>",
    );
    assert_eq!(
        cfg,
        json!({ "fields": ["a"], "count_field": "n", "reject_duplicates": true })
    );
    assert_eq!(found.len(), 1);
    let (cfg, found, _) = run(
        unique_rows_sorted,
        "<count_rows>Y</count_rows><fields><field><name>a</name></field></fields>",
    );
    assert_eq!(cfg, json!({ "fields": ["a"] }));
    assert_eq!(found.len(), 2);
    let (cfg, found, _) = run(
        unique_rows_hash,
        "<reject_duplicate_row>Y</reject_duplicate_row>",
    );
    assert_eq!(cfg, json!({ "reject_duplicates": true }));
    assert!(found.is_empty());
    let (cfg, _, _) = run(
        unique_rows_hash,
        "<fields><field><name>a</name></field><field><name>b</name></field></fields>",
    );
    assert_eq!(cfg, json!({ "fields": ["a", "b"] }));
}
