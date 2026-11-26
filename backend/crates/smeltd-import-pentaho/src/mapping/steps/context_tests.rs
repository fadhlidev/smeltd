//! Unit tests of the run-context converters.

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

/// Facts by code and description; near matches noted; others give up.
#[test]
fn system_info_fields() {
    let (cfg, found, gone) = run(
        get_system_info,
        "<fields>\
         <field><name>a</name><type>system date (fixed)</type></field>\
         <field><name>b</name><type>SystemDateVariable</type></field>\
         <field><name>c</name><type>Hostname</type></field>\
         <field><name>d</name><type>TodayStart</type></field>\
         <field><name>e</name><type>yesterday start</type></field>\
         <field><name>f</name><type>CurrentPID</type></field>\
         <field><name>g</name><type>available processors</type></field>\
         <field><name>h</name><type>KettleVersion</type></field>\
         <field><type>Hostname</type></field>\
         </fields>",
    );
    assert!(gone.is_none());
    assert_eq!(
        cfg,
        json!({ "fields": [
            { "name": "a", "info": "now" },
            { "name": "b", "info": "now" },
            { "name": "c", "info": "host_name" },
            { "name": "d", "info": "today" },
            { "name": "e", "info": "yesterday" },
            { "name": "f", "info": "process_id" },
            { "name": "g", "info": "cpu_count" },
            { "name": "h", "info": "engine_version" },
        ] })
    );
    assert_eq!(found.len(), 4);
    let (_, _, gone) = run(
        get_system_info,
        "<fields><field><name>x</name><type>IPAddress</type></field></fields>",
    );
    assert!(gone.expect("ip").contains("\"IPAddress\""));
    let (_, _, gone) = run(get_system_info, "");
    assert!(gone.expect("none").contains("no facts"));
}

/// Single references become variables with types and formats.
#[test]
fn get_variables_fields() {
    let (cfg, found, gone) = run(
        get_variables,
        "<fields>\
         <field><name>r</name><variable>${REGION}</variable><type>String</type><trim_type>none</trim_type></field>\
         <field><name>s</name><variable>%%since.date%%</variable><type>Date</type><format>dd/MM/yyyy</format></field>\
         <field><name>w</name><variable>${W}</variable><type>Weird</type><trim_type>both</trim_type></field>\
         <field><variable>${X}</variable></field>\
         </fields>",
    );
    assert!(gone.is_none());
    assert_eq!(
        cfg,
        json!({ "fields": [
            { "name": "r", "variable": "REGION" },
            { "name": "s", "variable": "since_date", "type": "date", "format": { "mask": "%d/%m/%Y" } },
            { "name": "w", "variable": "W" },
        ] })
    );
    assert_eq!(found.len(), 2);
    for v in [
        "a ${X}",
        "${A}${B}",
        "",
        "${Internal.Entry.Current.Directory}",
    ] {
        let body =
            format!("<fields><field><name>n</name><variable>{v}</variable></field></fields>");
        let (_, _, gone) = run(get_variables, &body);
        assert!(gone.expect(v).contains("not one variable"), "{v}");
    }
    let (_, _, gone) = run(get_variables, "<fields/>");
    assert!(gone.expect("none").contains("no variables"));
}

/// Names cleaned, scopes and defaults reported, reserved names give up.
#[test]
fn set_variables_fields() {
    let (cfg, found, gone) = run(
        set_variables,
        "<fields>\
         <field><field_name>max</field_name><variable_name>LAST_ID</variable_name><variable_type>ROOT_JOB</variable_type></field>\
         <field><field_name>n</field_name><variable_name>my.var</variable_name><variable_type>PARENT_JOB</variable_type><default_value>0</default_value></field>\
         <field><variable_name>X</variable_name></field>\
         </fields>",
    );
    assert!(gone.is_none());
    assert_eq!(
        cfg,
        json!({ "variables": [
            { "field": "max", "variable": "LAST_ID" },
            { "field": "n", "variable": "my_var" },
        ] })
    );
    assert_eq!(found.len(), 3);
    let (_, _, gone) = run(
        set_variables,
        "<fields><field><field_name>a</field_name><variable_name>today</variable_name></field></fields>",
    );
    assert!(gone.expect("builtin").contains("smeltd itself"));
    let (_, _, gone) = run(
        set_variables,
        "<fields><field><field_name>a</field_name><variable_name>SMELTD_X</variable_name></field></fields>",
    );
    assert!(gone.expect("reserved").contains("SMELTD_"));
    let (_, _, gone) = run(set_variables, "");
    assert!(gone.expect("none").contains("no variables"));
}

/// Results: nothing to set going in, typed fields coming out.
#[test]
fn results() {
    assert_eq!(run(to_result, "<x/>"), (json!({}), vec![], None));
    let (cfg, _, _) = run(
        from_result,
        "<fields><field><name>id</name><type>Integer</type></field>\
         <field><name>e</name><type>Odd</type></field><field/></fields>",
    );
    assert_eq!(
        cfg,
        json!({ "fields": [{ "name": "id", "type": "integer" }, { "name": "e" }] })
    );
    assert_eq!(run(from_result, "").0, json!({}));
}

/// Fields, rows, nulls, empty strings and escaped references.
#[test]
fn data_grid_rows() {
    let (cfg, found, gone) = run(
        data_grid,
        "<fields>\
         <field><name>code</name><type>String</type><field_null_if>-</field_null_if></field>\
         <field><name>n</name><type>Integer</type><set_empty_string>Y</set_empty_string></field>\
         <field><name>d</name><type>Date</type><format>yyyy-MM-dd</format></field>\
         <field><name>e</name><set_empty_string>Y</set_empty_string></field>\
         <field><name>x</name><type>Odd</type></field>\
         </fields><data>\
         <line><item>ID</item><item>1</item><item>2024-01-02</item><item>q</item><item>${V}</item><item>extra</item></line>\
         <line><item>-</item><item/><item></item></line>\
         </data>",
    );
    assert!(gone.is_none());
    assert_eq!(
        cfg,
        json!({
            "fields": [
                { "name": "code" },
                { "name": "n", "type": "integer" },
                { "name": "d", "type": "date", "format": { "mask": "%Y-%m-%d" } },
                { "name": "e" },
                { "name": "x" },
            ],
            "rows": [
                ["ID", "1", "2024-01-02", "", "$${V}"],
                [null, null, null, "", null],
            ],
        })
    );
    assert_eq!(found.len(), 3, "{found:?}");
    let (cfg, _, _) = run(data_grid, "<fields><field><name>a</name></field></fields>");
    assert_eq!(cfg, json!({ "fields": [{ "name": "a" }] }));
    let (_, _, gone) = run(data_grid, "<fields/>");
    assert!(gone.expect("none").contains("no fields"));
    let (_, _, gone) = run(data_grid, "<fields><field/></fields>");
    assert!(gone.expect("unnamed").contains("no name"));
}
