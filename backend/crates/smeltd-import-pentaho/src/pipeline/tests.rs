//! Unit tests of the pipeline converter.

use super::*;

/// Converts `body` wrapped in a pipeline root.
fn conv(body: &str) -> (Pipeline, Report) {
    let text = format!("<transformation>{body}</transformation>");
    let doc = crate::xml::parse("t.ktr", &text).expect("xml");
    convert("t.ktr", &doc, "fallback").expect("convert")
}

/// Wrong root element.
#[test]
fn wrong_root() {
    let doc = crate::xml::parse("t.ktr", "<job/>").expect("xml");
    let e = convert("t.ktr", &doc, "x").expect_err("root");
    assert!(e.to_string().contains("<job>"), "{e}");
}

/// Empty file: fallback name, tag, nothing else.
#[test]
fn empty_pipeline() {
    let (p, r) = conv("");
    assert_eq!(p.name, "fallback");
    assert_eq!(p.description, None);
    assert_eq!(p.tags, ["imported"]);
    assert!(p.nodes.is_empty() && p.links.is_empty() && p.notes.is_empty());
    assert!(r.entries().is_empty());
}

/// Copies: numbers kept, zero or text becomes 1 with a warning.
#[test]
fn copies() {
    let (p, r) = conv(
        "<step><name>a</name><type>Dummy</type><copies>3</copies></step>\
         <step><name>b</name><type>Dummy</type><copies>0</copies></step>\
         <step><name>c</name><type>Dummy</type><copies>${X}</copies></step>",
    );
    let c: Vec<u32> = p.nodes.iter().map(|n| n.copies).collect();
    assert_eq!(c, [3, 1, 1]);
    assert_eq!(r.count(Code::ChangedSetting), 2);
}

/// Round-robin is kept only where a step feeds several links; the source
/// default (no `distribute`) is round-robin.
#[test]
fn movement() {
    let (p, _) = conv(
        "<order><hop><from>a</from><to>b</to></hop><hop><from>a</from><to>c</to></hop>\
         <hop><from>b</from><to>c</to></hop></order>\
         <step><name>a</name><type>Dummy</type></step>\
         <step><name>b</name><type>Dummy</type><distribute>Y</distribute></step>\
         <step><name>c</name><type>Dummy</type></step>",
    );
    assert_eq!(p.nodes[0].movement, Movement::Distribute);
    assert_eq!(p.nodes[1].movement, Movement::Copy);
    let (p, _) = conv(
        "<order><hop><from>a</from><to>b</to></hop><hop><from>a</from><to>c</to></hop></order>\
         <step><name>a</name><type>Dummy</type><distribute>N</distribute></step>\
         <step><name>b</name><type>Dummy</type></step><step><name>c</name><type>Dummy</type></step>",
    );
    assert_eq!(p.nodes[0].movement, Movement::Copy);
    // One link per port: nothing to take turns on.
    let (p, _) = conv(
        "<order><hop><from>f</from><to>b</to></hop><hop><from>f</from><to>c</to></hop></order>\
         <step><name>f</name><type>FilterRows</type><send_true_to>b</send_true_to>\
         <send_false_to>c</send_false_to><compare><condition><leftvalue>x</leftvalue>\
         <function>IS NULL</function></condition></compare></step>\
         <step><name>b</name><type>Dummy</type></step><step><name>c</name><type>Dummy</type></step>",
    );
    assert_eq!(p.nodes[0].movement, Movement::Copy);
}

/// A supported step that gives up becomes a placeholder: no ports, no
/// findings, the reason in the report.
#[test]
fn given_up_step() {
    let (p, r) = conv(
        "<order><hop><from>f</from><to>b</to></hop></order>\
         <step><name>f</name><type>FilterRows</type><send_true_to>b</send_true_to></step>\
         <step><name>b</name><type>Dummy</type></step>",
    );
    assert_eq!(p.nodes[0].node_type, "dummy");
    assert_eq!(p.links[0].port, None);
    assert_eq!(r.count(Code::Placeholder), 1);
    assert!(r.entries()[0].message.contains("never holds"), "{r:?}");
    assert_eq!(p.notes.len(), 1);
}

/// Placeholders keep the source step in a note, cut when very long.
#[test]
fn placeholder_notes() {
    let big = "x".repeat(NOTE_LIMIT + 10);
    let (p, r) = conv(&format!(
        "<step><name>s</name><type>Nope</type><v>{big}</v><GUI><xloc>5</xloc><yloc>6</yloc></GUI></step>\
         <step><name>t</name><type>Nope</type></step>"
    ));
    assert_eq!(p.nodes[0].node_type, "dummy");
    assert!(p.nodes[0].config.is_empty());
    assert_eq!(r.count(Code::Placeholder), 2);
    assert!(
        p.notes[0]
            .text
            .starts_with("Placeholder \"s\" (source type Nope)")
    );
    assert!(p.notes[0].text.ends_with("\n..."));
    assert_eq!(p.notes[0].at, [5.0, 66.0]);
    assert!(p.notes[1].text.ends_with("</step>"));
    assert_eq!(p.notes[1].at, [0.0, 60.0]);
    assert_eq!(p.layout.len(), 1);
}

/// Planned and retired steps say why they became placeholders.
#[test]
fn placeholder_messages() {
    let (p, r) = conv(
        "<step><name>a</name><type>ParquetInput</type></step>\
         <step><name>b</name><type>SAPINPUT</type></step>",
    );
    assert!(p.nodes.iter().all(|n| n.node_type == "dummy"));
    let m: Vec<&str> = r.entries().iter().map(|e| e.message.as_str()).collect();
    assert!(
        m[0].contains("\"parquet_input\" arrives in phase 3"),
        "{m:?}"
    );
    assert!(m[1].contains("retired"), "{m:?}");
}

/// Positions read from `GUI` or plain elements; partial ones are none.
#[test]
fn positions() {
    let doc = crate::xml::parse("t", "<a><xloc>1</xloc><yloc>2.5</yloc></a>").expect("xml");
    assert_eq!(position(doc.root_element()), Some([1.0, 2.5]));
    let doc = crate::xml::parse("t", "<a><GUI><xloc>1</xloc></GUI></a>").expect("xml");
    assert_eq!(position(doc.root_element()), None);
}

/// Notes without text are left out.
#[test]
fn notes() {
    let (p, _) = conv(
        "<notepads><notepad><note>hi</note></notepad><notepad><xloc>1</xloc></notepad></notepads>",
    );
    assert_eq!(p.notes.len(), 1);
    assert_eq!(p.notes[0].at, [0.0, 0.0]);
}

/// Disabled error handling makes a normal link.
#[test]
fn disabled_error_handling() {
    let (p, _) = conv(
        "<order><hop><from>a</from><to>b</to></hop></order>\
         <step><name>a</name><type>Dummy</type></step><step><name>b</name><type>Dummy</type></step>\
         <step_error_handling><error><source_step>a</source_step><target_step>b</target_step>\
         <is_enabled>N</is_enabled></error><error><source_step>a</source_step></error></step_error_handling>",
    );
    assert_eq!(p.links[0].kind, LinkKind::Main);
}
