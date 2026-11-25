//! Unit tests of the routing node converters.

use serde_json::json;

use super::*;

/// Runs `f` on the step `body` and returns the whole context parts.
fn run(f: fn(&mut Ctx<'_, '_>), body: &str) -> Out {
    let text = format!("<step>{body}</step>");
    let doc = crate::xml::parse("t", &text).expect("xml");
    let mut c = Ctx::new(doc.root_element());
    f(&mut c);
    Out {
        config: serde_json::to_value(&c.config).expect("json"),
        ports: c.ports.into_iter().collect(),
        inputs: c.inputs.into_iter().collect(),
        default_port: c.default_port,
        abandoned: c.abandoned,
        findings: c.findings.into_iter().map(|f| f.message).collect(),
    }
}

/// What a converter left in its context.
#[derive(Debug)]
struct Out {
    /// Config as JSON.
    config: Value,
    /// Target step to port.
    ports: Vec<(String, String)>,
    /// Source step to input.
    inputs: Vec<(String, String)>,
    /// Port of other links.
    default_port: Option<String>,
    /// Why it became a placeholder.
    abandoned: Option<String>,
    /// Finding messages.
    findings: Vec<String>,
}

/// A simple condition.
const COND: &str = "<compare><condition><leftvalue>a</leftvalue><function>IS NULL</function></condition></compare>";

/// Targets become ports; without targets every link takes `true`.
#[test]
fn filter_ports() {
    let o = run(
        filter_records,
        &format!("{COND}<send_true_to>T</send_true_to><send_false_to>F</send_false_to>"),
    );
    assert_eq!(
        o.config,
        json!({ "condition": { "field": "a", "op": "is_null" } })
    );
    assert_eq!(
        o.ports,
        [("F".into(), "false".into()), ("T".into(), "true".into())]
    );
    assert_eq!(o.default_port, None);
    let o = run(
        filter_records,
        &format!("{COND}<send_false_to>F</send_false_to>"),
    );
    assert_eq!(o.ports, [("F".into(), "false".into())]);
    assert_eq!(o.default_port, None);
    let o = run(filter_records, COND);
    assert!(o.ports.is_empty());
    assert_eq!(o.default_port.as_deref(), Some("true"));
    assert!(o.abandoned.is_none());
}

/// Constant or unconvertible conditions make a placeholder.
#[test]
fn filter_gives_up() {
    let o = run(filter_records, "");
    assert!(o.abandoned.expect("empty").contains("never holds"));
    let o = run(
        filter_records,
        "<compare><condition><function>TRUE</function></condition></compare>",
    );
    assert!(o.abandoned.expect("true").contains("always holds"));
    let o = run(
        filter_records,
        "<compare><condition><leftvalue>a</leftvalue><function>?</function></condition></compare>",
    );
    assert!(o.abandoned.expect("bad").contains("\"?\""));
}

/// Cases grouped per target, ports unique, default target, format.
#[test]
fn switch_cases() {
    let o = run(
        switch,
        "<fieldname>c</fieldname><case_value_format>yyyy-MM-dd</case_value_format>\
         <cases>\
         <case><value>ID</value><target_step>Asia</target_step></case>\
         <case><value>NL</value><target_step>Europe!</target_step></case>\
         <case><value>SG</value><target_step>Asia</target_step></case>\
         <case><value>x</value><target_step>default</target_step></case>\
         <case><value>y</value><target_step>Europe?</target_step></case>\
         <case><target_step>Asia</target_step></case>\
         <case><value>z</value></case>\
         <case><value>o</value><target_step>Other</target_step></case>\
         </cases><default_target_step>Other</default_target_step>",
    );
    assert_eq!(
        o.config,
        json!({
            "field": "c",
            "format": { "mask": "%Y-%m-%d" },
            "cases": [
                { "port": "asia", "values": ["ID", "SG"] },
                { "port": "europe", "values": ["NL"] },
                { "port": "default_case", "values": ["x"] },
                { "port": "europe_2", "values": ["y"] },
            ]
        })
    );
    assert_eq!(
        o.ports,
        [
            ("Asia".into(), "asia".into()),
            ("Europe!".into(), "europe".into()),
            ("Europe?".into(), "europe_2".into()),
            ("Other".into(), "default".into()),
            ("default".into(), "default_case".into()),
        ]
    );
    assert_eq!(o.default_port.as_deref(), Some("default"));
    assert_eq!(o.findings.len(), 1, "{:?}", o.findings);
}

/// Format problems are reported; missing field, contains mode and no cases
/// make a placeholder.
#[test]
fn switch_edge_cases() {
    let o = run(
        switch,
        "<fieldname>c</fieldname><case_value_decimal>ab</case_value_decimal>\
         <cases><case><value>1</value><target_step>A</target_step></case></cases>",
    );
    assert!(o.abandoned.is_none());
    assert!(
        o.findings[0].contains("not one character"),
        "{:?}",
        o.findings
    );
    assert!(
        run(switch, "")
            .abandoned
            .expect("field")
            .contains("no field")
    );
    assert!(
        run(
            switch,
            "<fieldname>c</fieldname><use_contains>Y</use_contains>"
        )
        .abandoned
        .expect("contains")
        .contains("contains")
    );
    assert!(
        run(switch, "<fieldname>c</fieldname><cases/>")
            .abandoned
            .expect("cases")
            .contains("no case")
    );
}

/// Threshold, message, safe stop and logged rows.
#[test]
fn abort() {
    let o = run(
        abort_pipeline,
        "<row_threshold>5</row_threshold><message>stop ${X}</message>",
    );
    assert_eq!(o.config, json!({ "threshold": 5, "message": "stop ${X}" }));
    assert!(o.findings.is_empty());
    let o = run(
        abort_pipeline,
        "<row_threshold>many</row_threshold><abort_option>SAFE_STOP</abort_option>\
         <always_log_rows>Y</always_log_rows>",
    );
    assert_eq!(o.config, json!({}));
    assert_eq!(o.findings.len(), 3);
}

/// Head and tail steps become inputs; missing or equal ones give up.
#[test]
fn append() {
    let o = run(
        append_streams,
        "<head_name>A</head_name><tail_name>B</tail_name>",
    );
    assert_eq!(
        o.inputs,
        [("A".into(), "head".into()), ("B".into(), "tail".into())]
    );
    assert!(o.abandoned.is_none());
    assert!(
        run(
            append_streams,
            "<head_name>A</head_name><tail_name>A</tail_name>"
        )
        .abandoned
        .is_some()
    );
    assert!(run(append_streams, "").abandoned.is_some());
}

/// Both outcomes to one step can't be split by ports.
#[test]
fn filter_same_targets() {
    let o = run(
        filter_records,
        &format!("{COND}<send_true_to>T</send_true_to><send_false_to>T</send_false_to>"),
    );
    assert!(o.abandoned.expect("same").contains("same step"));
}
