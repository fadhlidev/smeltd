//! Unit tests of the file writing converters.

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

/// Asserts that `f` gives up on `body` with a reason containing `why`.
fn gives_up(f: fn(&mut Ctx<'_, '_>), body: &str, why: &str) {
    let (_, _, gone) = run(f, body);
    let gone = gone.unwrap_or_else(|| panic!("no give-up for {body}"));
    assert!(gone.contains(why), "{why}: {gone}");
}

/// Text output: appending, gzip, line ends, mixed null texts, name parts.
#[test]
fn text() {
    let (cfg, found, gone) = run(
        text_file_output,
        "<file><name>o</name><append>Y</append><split>Y</split><splitevery>5</splitevery>\
         <SpecifyFormat>Y</SpecifyFormat><pad>Y</pad></file>\
         <header>N</header><format>None</format><compression>GZip</compression>\
         <footer>Y</footer><endedLine>x</endedLine>\
         <fields><field><name>a</name><nullif>-</nullif></field>\
         <field><name>b</name><nullif>?</nullif></field><field/></fields>",
    );
    assert!(gone.is_none());
    assert_eq!(
        cfg,
        json!({ "file": "o", "header": false, "compression": "gzip", "append": true,
                "null": "-", "fields": [{ "name": "a" }, { "name": "b" }] })
    );
    assert_eq!(found.len(), 8, "{found:?}");
    let (cfg, _, _) = run(text_file_output, "<file><name>o</name></file>");
    assert_eq!(cfg, json!({ "file": "o", "header": false }));
    gives_up(
        text_file_output,
        "<fileNameInField>Y</fileNameInField>",
        "from a field",
    );
    gives_up(text_file_output, "", "writes no file");
    gives_up(text_file_output, "<file><name/></file>", "names no file");
    gives_up(
        text_file_output,
        "<file><name>o</name><is_command>Y</is_command></file>",
        "command",
    );
    gives_up(
        text_file_output,
        "<file><name>o</name></file><compression>Zip</compression>",
        "Zip",
    );
}

/// JSON output to a field, to a file, or both.
#[test]
fn json() {
    let (cfg, found, gone) = run(
        json_output,
        "<operation_type>both</operation_type><outputValue>doc</outputValue>\
         <jsonBloc>b</jsonBloc><nrRowsInBloc>10</nrRowsInBloc>\
         <compatibility_mode>Y</compatibility_mode>\
         <file><name>o</name><extention>json</extention></file>\
         <fields><field><name>a</name><element>a</element></field></fields>",
    );
    assert!(gone.is_none());
    assert_eq!(
        cfg,
        json!({ "output_field": "doc", "file": "o.json", "block": "b",
                "fields": [{ "name": "a" }] })
    );
    assert_eq!(found.len(), 3, "{found:?}");
    let (cfg, _, _) = run(
        json_output,
        "<operation_type>outputvalue</operation_type><outputValue>d</outputValue>",
    );
    assert_eq!(cfg, json!({ "output_field": "d" }));
    gives_up(
        json_output,
        "<operation_type>outputvalue</operation_type>",
        "names none",
    );
    gives_up(json_output, "", "writes no file");
    gives_up(
        json_output,
        "<file><name>o</name><servlet_output>Y</servlet_output></file>",
        "web response",
    );
    gives_up(
        json_output,
        "<file><name>o</name><append>Y</append></file>",
        "existing file",
    );
}

/// Workbook output: sheet, appending, titles, starting cell.
#[test]
fn excel() {
    let (cfg, found, gone) = run(
        excel_output,
        "<file><name>o</name><extention>xlsx</extention><protect_sheet>Y</protect_sheet></file>\
         <header>Y</header><appendLines>Y</appendLines><startingCell>a1</startingCell>\
         <template><enabled>Y</enabled></template>\
         <fields><field><name>a</name><title>A</title></field></fields>",
    );
    assert!(gone.is_none());
    assert_eq!(
        cfg,
        json!({ "file": "o.xlsx", "header": true, "append": true,
                "fields": [{ "name": "a", "key": "A" }] })
    );
    assert_eq!(found.len(), 2, "{found:?}");
    gives_up(
        excel_output,
        "<file><name>o</name></file><startingCell>B2</startingCell>",
        "after cell A1",
    );
    gives_up(excel_output, "", "writes no file");
}
