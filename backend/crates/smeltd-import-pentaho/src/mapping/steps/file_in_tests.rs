//! Unit tests of the file reading converters.

use serde_json::json;

use super::*;

/// What a converter left in its context: config, finding messages and
/// the reason it gave up.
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

/// One plain field.
const FIELDS: &str = "<fields><field><name>a</name></field></fields>";

/// Asserts that `f` gives up on `body` with a reason containing `why`.
fn gives_up(f: fn(&mut Ctx<'_, '_>), body: &str, why: &str) {
    let (_, _, gone) = run(f, body);
    let gone = gone.unwrap_or_else(|| panic!("no give-up for {body}"));
    assert!(gone.contains(why), "{why}: {gone}");
}

/// CSV input: file, characters, header; other sets and accepted names give up.
#[test]
fn csv() {
    let (cfg, found, gone) = run(
        csv_file_input,
        &format!(
            "<filename>a.csv</filename><separator>\t</separator><enclosure/><header>N</header>\
             <include_filename>Y</include_filename><limit>5</limit><rownum_field>r</rownum_field>\
             <error_ignored>Y</error_ignored>{FIELDS}"
        ),
    );
    assert!(gone.is_none());
    assert_eq!(
        cfg,
        json!({ "file": "a.csv", "header": false, "delimiter": "\t", "fields": [{ "name": "a" }] })
    );
    assert_eq!(found.len(), 4, "{found:?}");
    gives_up(csv_file_input, FIELDS, "no file");
    gives_up(
        csv_file_input,
        "<filename>a</filename><encoding>ISO-8859-1</encoding>",
        "ISO-8859-1",
    );
    gives_up(
        csv_file_input,
        "<filename>a</filename><accept_filenames>Y</accept_filenames>",
        "file names sent",
    );
    gives_up(csv_file_input, "<filename>a</filename>", "no fields");
}

/// Text input: delimited by default, compression, file name field, filters.
#[test]
fn text() {
    let (cfg, found, gone) = run(
        text_file_input,
        &format!(
            "<file><name>a.txt</name><type>CSV</type><compression>None</compression></file>\
             <separator>,</separator><header>Y</header><nr_headerlines>1</nr_headerlines>\
             <include>Y</include><footer>Y</footer><filters><filter/></filters>{FIELDS}"
        ),
    );
    assert!(gone.is_none());
    assert_eq!(
        cfg,
        json!({ "file": "a.txt", "header": true, "delimiter": ",", "fields": [{ "name": "a" }] })
    );
    assert_eq!(found.len(), 2, "{found:?}");
    gives_up(
        text_file_input,
        "<file><name>a</name><compression>Zip</compression></file>",
        "Zip",
    );
    gives_up(text_file_input, "", "no file");
    gives_up(
        text_file_input,
        "<accept_filenames>Y</accept_filenames>",
        "file names sent",
    );
}

/// JSON input from a file or from a field.
#[test]
fn json() {
    let (cfg, _, gone) = run(
        json_input,
        "<IsInFields>Y</IsInFields><valueField>doc</valueField>\
         <removeSourceField>Y</removeSourceField>\
         <fields><field><name>a</name><path>$.a</path></field>\
         <field><name>b</name></field></fields>",
    );
    assert!(gone.is_none());
    assert_eq!(
        cfg,
        json!({ "source_field": "doc", "fields": [{ "name": "a", "path": "$.a" }] })
    );
    let (cfg, _, _) = run(
        json_input,
        "<file><name>a.json</name></file><include>Y</include><include_field>f</include_field>\
         <fields><field><name>a</name><path>$.a</path></field></fields>",
    );
    assert_eq!(cfg["file_name_field"], json!("f"));
    gives_up(json_input, "<readurl>Y</readurl>", "web");
    gives_up(json_input, "<IsInFields>Y</IsInFields>", "names none");
    gives_up(json_input, "<file><name>a</name></file>", "no fields");
    gives_up(json_input, "", "no file");
    gives_up(json_input, "<accept_filenames>Y</accept_filenames>", "sent");
}

/// Workbook input: sheets, start rows, number formats.
#[test]
fn excel() {
    let (cfg, found, gone) = run(
        excel_input,
        "<file><name>a.xlsx</name></file><header>N</header>\
         <sheets><sheet><name>S</name><startrow>0</startrow><startcol>0</startcol></sheet>\
         <sheet><startrow>3</startrow></sheet></sheets>\
         <fields><field><name>n</name><type>Integer</type><format>#</format></field></fields>",
    );
    assert!(gone.is_none());
    assert_eq!(
        cfg,
        json!({ "file": "a.xlsx", "header": false, "sheets": ["S"],
                "fields": [{ "name": "n", "type": "integer" }] })
    );
    assert_eq!(found.len(), 1);
    gives_up(
        excel_input,
        "<file><name>a</name></file><sheets><sheet><name>S</name><startcol>2</startcol></sheet></sheets>",
        "after column A",
    );
    gives_up(
        excel_input,
        "<file><name>a</name></file><sheets><sheet><name>S</name><startrow>1</startrow></sheet>\
         <sheet><name>T</name><startrow>2</startrow></sheet></sheets>",
        "different rows",
    );
    gives_up(excel_input, "<file><name>a</name></file>", "no fields");
    gives_up(excel_input, "", "no file");
    gives_up(
        excel_input,
        "<accept_filenames>Y</accept_filenames>",
        "sent",
    );
}
