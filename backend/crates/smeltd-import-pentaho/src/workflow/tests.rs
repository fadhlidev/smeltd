//! Unit tests of the workflow converter.

use super::*;

/// Converts `body` wrapped in a workflow root.
fn conv(body: &str) -> (Workflow, Report) {
    let text = format!("<job>{body}</job>");
    let doc = crate::xml::parse("t.kjb", &text).expect("xml");
    convert("t.kjb", &doc, "fallback").expect("convert")
}

/// A begin entry named `name`.
fn start(name: &str) -> String {
    format!(
        "<entry><name>{name}</name><type>SPECIAL</type><start>Y</start><xloc>1</xloc><yloc>2</yloc></entry>"
    )
}

/// A hop between two entries.
fn hop(from: &str, to: &str, extra: &str) -> String {
    format!("<hop><from>{from}</from><to>{to}</to>{extra}</hop>")
}

/// Wrong root element.
#[test]
fn wrong_root() {
    let doc = crate::xml::parse("t.kjb", "<transformation/>").expect("xml");
    let e = convert("t.kjb", &doc, "x").expect_err("root");
    assert!(e.to_string().contains("<transformation>"), "{e}");
}

/// Empty file: fallback name, tag, nothing else.
#[test]
fn empty_workflow() {
    let (w, r) = conv("");
    assert_eq!(w.name, "fallback");
    assert_eq!(w.description, None);
    assert_eq!(w.tags, ["imported"]);
    assert!(w.tasks.is_empty() && w.edges.is_empty() && w.notes.is_empty());
    assert!(r.entries().is_empty());
}

/// Name, description and parameters come from the root.
#[test]
fn header() {
    let (w, _) = conv(
        "<name>Nightly</name><description>Loads</description>\
         <parameters><parameter><name>DAY</name><default_value>1</default_value></parameter></parameters>",
    );
    assert_eq!(w.name, "Nightly");
    assert_eq!(w.description.as_deref(), Some("Loads"));
    assert!(w.params.contains_key("DAY"));
}

/// Hop kinds: unconditional, true and false; disabled and unknown dropped.
#[test]
fn edge_kinds() {
    let body = format!(
        "<entries>{}\
         <entry><name>a</name><type>SUCCESS</type></entry>\
         <entry><name>b</name><type>SUCCESS</type></entry>\
         <entry><name>c</name><type>SUCCESS</type></entry></entries>\
         <hops>{}{}{}{}{}</hops>",
        start("Start"),
        hop("Start", "a", "<unconditional>Y</unconditional>"),
        hop("a", "b", "<evaluation>Y</evaluation>"),
        hop(
            "a",
            "c",
            "<evaluation>N</evaluation><unconditional>N</unconditional>"
        ),
        hop("b", "c", "<enabled>N</enabled>"),
        hop("b", "zzz", ""),
    );
    let (w, r) = conv(&body);
    let e: Vec<_> = w
        .edges
        .iter()
        .map(|e| (e.from.as_str(), e.to.as_str(), e.when))
        .collect();
    assert_eq!(
        e,
        [
            ("start", "a", EdgeCondition::Always),
            ("a", "b", EdgeCondition::OnSuccess),
            ("a", "c", EdgeCondition::OnFailure),
        ]
    );
    assert_eq!(w.tasks[0].task_type, "start");
    assert_eq!(w.layout["start"], [1.0, 2.0]);
    assert_eq!(r.count(Code::UnresolvedReference), 1);
    assert_eq!(r.count(Code::Skipped), 1);
    // "a" branches on success and failure: never both at once.
    assert_eq!(r.count(Code::ChangedSetting), 0);
}

/// Parallel entries fan out silently.
#[test]
fn parallel_fan_out() {
    let body = format!(
        "<entries>{}<entry><name>a</name><type>SUCCESS</type></entry>\
         <entry><name>b</name><type>SUCCESS</type></entry></entries><hops>{}{}</hops>",
        start("S").replace("<start>Y", "<parallel>Y</parallel><start>Y"),
        hop("S", "a", ""),
        hop("S", "b", ""),
    );
    let (_, r) = conv(&body);
    assert_eq!(r.count(Code::ChangedSetting), 0);
    let (_, r) = conv(&body.replace("<parallel>Y</parallel>", ""));
    assert_eq!(r.count(Code::ChangedSetting), 1);
}

/// Unreachable tasks are left out with a note; no start reports an error.
#[test]
fn reachability() {
    let body = format!(
        "<entries>{}<entry><name>lost</name><type>SUCCESS</type><xloc>5</xloc><yloc>5</yloc></entry>\
         </entries>",
        start("S")
    );
    let (w, r) = conv(&body);
    assert_eq!(w.tasks.len(), 1);
    assert!(!w.layout.contains_key("lost"));
    assert_eq!(w.notes.len(), 1);
    assert!(w.notes[0].text.contains("\"lost\""));
    assert_eq!(r.count(Code::Skipped), 1);

    let (w, r) = conv("<entries><entry><name>a</name><type>SUCCESS</type></entry></entries>");
    assert_eq!(w.tasks.len(), 1);
    assert_eq!(r.count(Code::Skipped), 1);
}

/// Edges back into the start are dropped; self loops stay.
#[test]
fn loops_into_start() {
    let body = format!(
        "<entries>{}<entry><name>a</name><type>SUCCESS</type></entry></entries><hops>{}{}{}</hops>",
        start("S"),
        hop("S", "a", ""),
        hop("a", "S", ""),
        hop("S", "S", ""),
    );
    let (w, r) = conv(&body);
    assert_eq!(w.edges.len(), 2);
    assert_eq!(r.count(Code::Skipped), 1);
}

/// Copies of one entry keep their own ids; hops tell them apart by number.
#[test]
fn entry_copies() {
    let body = format!(
        "<entries>{}<entry><name>d</name><type>SPECIAL</type><nr>0</nr></entry>\
         <entry><name>d</name><type>SPECIAL</type><nr>1</nr></entry></entries><hops>{}{}</hops>",
        start("S"),
        hop("S", "d", "<to_nr>0</to_nr>"),
        hop("d", "d", "<from_nr>0</from_nr><to_nr>1</to_nr>"),
    );
    let (w, _) = conv(&body);
    let ids: Vec<_> = w
        .tasks
        .iter()
        .map(|t| (t.id.as_str(), t.task_type.as_str()))
        .collect();
    assert_eq!(ids, [("s", "start"), ("d", "dummy"), ("d_1", "dummy")]);
    assert_eq!(w.edges[1].to, "d_1");
}

/// Unknown, planned and abandoned entries become placeholders with notes.
#[test]
fn placeholders() {
    let body = format!(
        "<entries>{}<entry><name>x</name><type>NOPE</type></entry>\
         <entry><name>y</name><type>EVAL</type></entry>\
         <entry><name>z</name><type>DELAY</type></entry>\
         <entry><name>t</name><type>TRANS</type><filename>a.ktr</filename><exec_per_row>Y</exec_per_row><maximumTimeout>x</maximumTimeout></entry>\
         </entries><hops>{}{}{}{}</hops>",
        start("S"),
        hop("S", "x", ""),
        hop("S", "y", "<parallel>Y</parallel>"),
        hop("S", "z", ""),
        hop("S", "t", ""),
    );
    let (w, r) = conv(&body);
    let types: Vec<_> = w.tasks.iter().map(|t| t.task_type.as_str()).collect();
    assert_eq!(types, ["start", "dummy", "dummy", "dummy", "run_pipeline"]);
    assert!(w.tasks[1].config.is_empty());
    assert!(w.tasks[4].for_each_record);
    assert_eq!(r.count(Code::Placeholder), 3);
    assert_eq!(w.notes.len(), 3);
    let msgs: Vec<_> = r.entries().iter().map(|e| e.message.clone()).collect();
    assert!(msgs.iter().any(|m| m.contains("\"NOPE\"")), "{msgs:?}");
    assert!(msgs.iter().any(|m| m.contains("phase 3")), "{msgs:?}");
    assert!(
        msgs.iter().any(|m| m.contains("no time to wait")),
        "{msgs:?}"
    );
}

/// Retired entries become placeholders with their own message.
#[test]
fn retired_entry() {
    let body = format!(
        "<entries>{}<entry><name>m</name><type>MS_ACCESS_BULK_LOAD</type></entry></entries><hops>{}</hops>",
        start("S"),
        hop("S", "m", "")
    );
    let (_, r) = conv(&body);
    assert!(r.entries().iter().any(|e| e.message.contains("retired")),);
}

/// Findings of converted entries land in the report under the entry.
#[test]
fn findings_reported() {
    let body = format!(
        "<entries>{}</entries>",
        start("S").replace("<start>Y", "<repeat>Y</repeat><start>Y")
    );
    let (_, r) = conv(&body);
    assert_eq!(r.count(Code::DroppedSetting), 1);
}

/// Copy keys: number 0 or none is the plain name.
#[test]
fn keys() {
    assert_eq!(key("a", None), "a");
    assert_eq!(key("a", Some("0")), "a");
    assert_eq!(key("a", Some("2")), "a 2");
}
