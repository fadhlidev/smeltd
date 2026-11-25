//! Unit tests of the field shaping converters.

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

/// Constants are typed; no fields gives up.
#[test]
fn add_constants_fields() {
    let (cfg, found, gone) = run(
        add_constants,
        "<fields><field><name>n</name><type>Integer</type><nullif>4</nullif></field>\
         <field><name>s</name><type>Weird</type><nullif>x</nullif></field></fields>",
    );
    assert_eq!(
        cfg,
        json!({ "fields": [
            { "name": "n", "type": "integer", "value": 4 },
            { "name": "s", "value": "x" },
        ] })
    );
    assert_eq!(found.len(), 1);
    assert!(gone.is_none());
    let (_, _, gone) = run(add_constants, "<fields/>");
    assert!(gone.expect("none").contains("no fields"));
}

/// Counter settings; a maximum is dropped when counting down.
#[test]
fn add_sequence_settings() {
    let (cfg, found, gone) = run(
        add_sequence,
        "<valuename>n</valuename><start_at>5</start_at><increment_by>2</increment_by>\
         <max_value>99</max_value><counter_name>c</counter_name>",
    );
    assert_eq!(
        cfg,
        json!({ "field": "n", "start": 5, "step": 2, "end": 99 })
    );
    assert_eq!(found.len(), 1);
    assert!(gone.is_none());
    let (cfg, _, _) = run(
        add_sequence,
        "<valuename>n</valuename><increment_by>-1</increment_by><max_value>99</max_value>",
    );
    assert_eq!(cfg, json!({ "field": "n", "step": -1 }));
    let (_, _, gone) = run(add_sequence, "<use_database>Y</use_database>");
    assert!(gone.expect("db").contains("database"));
    let (_, _, gone) = run(add_sequence, "");
    assert!(gone.expect("field").contains("no field"));
}

/// Target, fields and separator; dropped extras are reported.
#[test]
fn concat_fields_settings() {
    let (cfg, found, gone) = run(
        concat_fields,
        "<separator>, </separator><enclosure>\"</enclosure><enclosure_forced>Y</enclosure_forced>\
         <fields><field><name>a</name><format>#</format></field><field><name>b</name></field>\
         <field><name> </name></field></fields>\
         <ConcatFields><targetFieldName>t</targetFieldName>\
         <removeSelectedFields>Y</removeSelectedFields></ConcatFields>",
    );
    assert_eq!(
        cfg,
        json!({ "target": "t", "fields": ["a", "b"], "separator": ", " })
    );
    assert_eq!(found.len(), 3, "{found:?}");
    assert!(gone.is_none());
    let (cfg, found, _) = run(
        concat_fields,
        "<fields><field><name>a</name><trim_type>none</trim_type><length>-1</length></field></fields>\
         <ConcatFields><targetFieldName>t</targetFieldName></ConcatFields>",
    );
    assert_eq!(cfg, json!({ "target": "t", "fields": ["a"] }));
    assert!(found.is_empty());
    let (_, _, gone) = run(
        concat_fields,
        "<fields><field><name>a</name></field></fields>",
    );
    assert!(gone.expect("target").contains("target"));
    let (_, _, gone) = run(
        concat_fields,
        "<ConcatFields><targetFieldName>t</targetFieldName></ConcatFields>",
    );
    assert!(gone.expect("fields").contains("no fields"));
}

/// Picks, renames, metadata and removals.
#[test]
fn select_values_picks() {
    let (cfg, found, gone) = run(
        select_values,
        "<fields>\
         <field><name>a</name><rename>b</rename><length>5</length></field>\
         <field><name>c</name><rename>c</rename></field>\
         <field><name/></field>\
         <select_unspecified>Y</select_unspecified>\
         <remove><name>x</name></remove><remove><name>x</name></remove><remove><name>a</name></remove>\
         <meta><name>b</name><rename>bb</rename><type>BigNumber</type><precision>2</precision>\
         <conversion_mask>#.##</conversion_mask><decimal_symbol>,</decimal_symbol></meta>\
         <meta><name>c</name><type>Odd</type></meta>\
         <meta><name>d</name><type>Date</type><conversion_mask>yyyy-MM-dd</conversion_mask></meta>\
         <meta><name/></meta>\
         </fields>",
    );
    assert_eq!(
        cfg,
        json!({
            "fields": [
                { "name": "a", "rename": "bb", "type": "big_number", "scale": 2,
                  "format": { "mask": "#.##", "decimal": "," } },
                { "name": "c" },
                { "name": "d", "type": "date", "format": { "mask": "%Y-%m-%d" } },
            ],
            "keep_rest": true,
            "remove": ["x"],
        })
    );
    assert!(gone.is_none());
    assert_eq!(found.len(), 4, "{found:?}");
}

/// Metadata only keeps every field; metadata of unpicked fields is ignored
/// when the rest is dropped; removals alone work.
#[test]
fn select_values_variants() {
    let (cfg, found, _) = run(
        select_values,
        "<fields><meta><name>d</name><type>-</type><rename>e</rename></meta></fields>",
    );
    assert_eq!(
        cfg,
        json!({ "fields": [{ "name": "d", "rename": "e" }], "keep_rest": true })
    );
    assert_eq!(found.len(), 1);
    let (cfg, _, _) = run(
        select_values,
        "<fields><field><name>a</name></field><meta><name>z</name><type>Integer</type></meta></fields>",
    );
    assert_eq!(cfg, json!({ "fields": [{ "name": "a" }] }));
    let (cfg, _, _) = run(
        select_values,
        "<fields><remove><name>x</name></remove></fields>",
    );
    assert_eq!(cfg, json!({ "remove": ["x"] }));
    let (_, _, gone) = run(select_values, "<fields/>");
    assert!(gone.is_some());
    let (_, _, gone) = run(select_values, "");
    assert!(gone.is_some());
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

/// Parts with types and formats; ids, enclosures and extras.
#[test]
fn split_fields_parts() {
    let (cfg, found, gone) = run(
        split_fields,
        "<splitfield>line</splitfield><delimiter>;</delimiter><enclosure>\"</enclosure><fields>\
         <field><name>a</name><type>String</type><trimtype>none</trimtype></field>\
         <field><name>n</name><type>Integer</type><format>#</format><group>.</group></field>\
         <field><name>w</name><type>Weird</type><nullif>-</nullif></field>\
         <field><type>String</type></field></fields>",
    );
    assert_eq!(
        cfg,
        json!({
            "field": "line",
            "separator": ";",
            "into": [
                { "name": "a" },
                { "name": "n", "type": "integer", "format": { "mask": "#", "grouping": "." } },
                { "name": "w" },
            ],
        })
    );
    assert_eq!(found.len(), 3, "{found:?}");
    assert!(gone.is_none());
    let (_, _, gone) = run(
        split_fields,
        "<splitfield>l</splitfield><delimiter>;</delimiter><fields><field><name>a</name><id>x</id></field></fields>",
    );
    assert!(gone.expect("id").contains("by id"));
    let (_, _, gone) = run(
        split_fields,
        "<splitfield>l</splitfield><delimiter>;</delimiter>",
    );
    assert!(gone.expect("none").contains("no fields"));
    let (_, _, gone) = run(split_fields, "<splitfield>l</splitfield>");
    assert!(gone.expect("sep").contains("separator"));
    let (_, _, gone) = run(split_fields, "");
    assert!(gone.expect("field").contains("no field"));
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
