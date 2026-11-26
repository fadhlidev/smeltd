//! Unit tests of the run-steering task converters.

use serde_json::json;

use super::*;
use crate::report::Code;

/// What a converter left behind: config, findings, give-up reason, the
/// per-record flag and the new type.
struct Out {
    /// Config as JSON.
    cfg: Value,
    /// `(code, message)` per finding.
    found: Vec<(Code, String)>,
    /// Why it gave up.
    abandoned: Option<String>,
    /// `for_each_record`.
    each: bool,
    /// Type override.
    retype: Option<&'static str>,
}

/// Runs `f` on the entry element holding `body`.
fn run(f: fn(&mut Ctx<'_, '_>), body: &str) -> Out {
    let text = format!("<entry>{body}</entry>");
    let doc = crate::xml::parse("t", &text).expect("xml");
    let mut c = Ctx::new(doc.root_element());
    f(&mut c);
    Out {
        cfg: serde_json::to_value(&c.config).expect("json"),
        found: c
            .findings
            .iter()
            .map(|f| (f.code, f.message.clone()))
            .collect(),
        abandoned: c.abandoned.clone(),
        each: c.each_record,
        retype: c.retype,
    }
}

/// Begin markers stay `start`; repeat and schedule are reported; a no-op
/// marker becomes `dummy`.
#[test]
fn special_entries() {
    let o = run(special, "<start>Y</start>");
    assert_eq!((o.retype, o.found.len()), (None, 0));
    let o = run(
        special,
        "<start>Y</start><repeat>Y</repeat><schedulerType>1</schedulerType>",
    );
    assert_eq!(o.found.len(), 2);
    assert!(o.found.iter().all(|(c, _)| *c == Code::DroppedSetting));
    let o = run(special, "<start>Y</start><schedulerType>0</schedulerType>");
    assert!(o.found.is_empty());
    let o = run(special, "<dummy>Y</dummy>");
    assert_eq!(o.retype, Some("dummy"));
}

/// `success` takes nothing; `abort` keeps its message.
#[test]
fn success_and_abort() {
    assert_eq!(run(success, "<x>1</x>").cfg, json!({}));
    assert_eq!(run(abort, "").cfg, json!({}));
    assert_eq!(run(abort, "<message> </message>").cfg, json!({}));
    assert_eq!(
        run(abort, "<message>Stop %%X%%</message>").cfg,
        json!({ "message": "Stop ${X}" })
    );
}

/// Seconds, minutes and hours; bad or out-of-range waits give up.
#[test]
fn delays() {
    let s = |b: &str| run(delay, b);
    assert_eq!(
        s("<maximumTimeout>5</maximumTimeout>").cfg,
        json!({ "seconds": 5.0 })
    );
    assert_eq!(
        s("<maximumTimeout>2</maximumTimeout><scaletime>0</scaletime>").cfg,
        json!({ "seconds": 2.0 })
    );
    assert_eq!(
        s("<maximumTimeout>2</maximumTimeout><scaletime>1</scaletime>").cfg,
        json!({ "seconds": 120.0 })
    );
    assert_eq!(
        s("<maximumTimeout>1.5</maximumTimeout><scaletime>2</scaletime>").cfg,
        json!({ "seconds": 5400.0 })
    );
    assert!(s("").abandoned.is_some());
    assert!(
        s("<maximumTimeout>${W}</maximumTimeout>")
            .abandoned
            .is_some_and(|a| a.contains("${W}"))
    );
    assert!(s("<maximumTimeout>-1</maximumTimeout>").abandoned.is_some());
    assert!(
        s("<maximumTimeout>200</maximumTimeout><scaletime>2</scaletime>")
            .abandoned
            .is_some()
    );
}

/// Child files: path converted, per-record flag, dropped settings.
#[test]
fn children() {
    let o = run(
        run_pipeline,
        "<filename>${Internal.Entry.Current.Directory}/Load Orders.ktr</filename>",
    );
    assert_eq!(o.cfg, json!({ "pipeline": "load_orders.pipeline.yaml" }));
    assert!(o.found.is_empty(), "{:?}", o.found);
    let o = run(
        run_workflow,
        "<filename>sub/Child.KJB</filename><exec_per_row>Y</exec_per_row>\
         <arg_from_previous>Y</arg_from_previous>\
         <parameters><parameter><name>A</name></parameter></parameters>\
         <argument0>x</argument0><wait_until_finished>N</wait_until_finished>",
    );
    assert_eq!(o.cfg, json!({ "workflow": "sub/child.workflow.yaml" }));
    assert!(o.each);
    assert_eq!(o.found.len(), 4, "{:?}", o.found);
    let o = run(
        run_pipeline,
        "<specification_method>rep_name</specification_method>\
         <filename>ignored.ktr</filename><transname>Load</transname><directory>/etl/</directory>",
    );
    assert_eq!(o.cfg, json!({ "pipeline": "etl/load.pipeline.yaml" }));
    assert_eq!(o.found[0].0, Code::ChangedSetting);
    let o = run(run_pipeline, "<transname>Load</transname>");
    assert_eq!(o.cfg, json!({ "pipeline": "load.pipeline.yaml" }));
    assert!(run(run_workflow, "").abandoned.is_some());
    let o = run(
        run_pipeline,
        "<filename>a.ktr</filename><arguments><argument>v</argument></arguments>\
         <parameters><parameter><value>x</value></parameter></parameters>",
    );
    assert_eq!(o.found.len(), 1, "{:?}", o.found);
}

/// Converted names of referenced files.
#[test]
fn references() {
    assert_eq!(
        reference("a/B c.ktr", "ktr", "pipeline"),
        "a/b_c.pipeline.yaml"
    );
    assert_eq!(
        reference("a\\b.kjb", "kjb", "workflow"),
        "a/b.workflow.yaml"
    );
    assert_eq!(reference("x.txt", "ktr", "pipeline"), "x_txt.pipeline.yaml");
    assert_eq!(
        reference("${DIR}/${NAME}.ktr", "ktr", "pipeline"),
        "${DIR}/${NAME}.pipeline.yaml"
    );
}

/// Values: references kept only when filled in; scopes and names reported.
#[test]
fn set_variable_lines() {
    let o = run(
        set_values,
        "<replacevars>Y</replacevars><fields>\
         <field><variable_name>A</variable_name><variable_value>%%B%%</variable_value><variable_type>JVM</variable_type></field>\
         <field><variable_name>c d</variable_name><variable_value>x</variable_value><variable_type>CURRENT_JOB</variable_type></field>\
         <field><variable_value>skip</variable_value></field>\
         </fields>",
    );
    assert_eq!(
        o.cfg,
        json!({ "variables": [
            { "name": "A", "value": "${B}" },
            { "name": "c_d", "value": "x" },
        ]})
    );
    assert_eq!(o.found.len(), 2, "{:?}", o.found);
    let o = run(
        set_values,
        "<fields><field><variable_name>A</variable_name><variable_value>${B}</variable_value></field></fields>\
         <filename>v.properties</filename>",
    );
    assert_eq!(
        o.cfg,
        json!({ "variables": [{ "name": "A", "value": "$${B}" }] })
    );
    assert_eq!(o.found[0].0, Code::DroppedSetting);
    let o = run(
        set_values,
        "<fields><field><variable_name>A</variable_name></field></fields>",
    );
    assert_eq!(
        o.cfg,
        json!({ "variables": [{ "name": "A", "value": "" }] })
    );
    assert!(
        run(set_values, "<filename>v</filename>")
            .abandoned
            .is_some_and(|a| a.contains("file"))
    );
    assert!(
        run(set_values, "")
            .abandoned
            .is_some_and(|a| a.contains("no variables"))
    );
    assert!(
        run(
            set_values,
            "<fields><field><variable_name>SMELTD_X</variable_name></field></fields>"
        )
        .abandoned
        .is_some()
    );
}

/// Inline scripts, script files, folders and arguments.
#[test]
fn shells() {
    let o = run(
        shell,
        "<insertScript>Y</insertScript><script>echo %%A%%</script>\
         <work_directory>/tmp</work_directory><exec_per_row>Y</exec_per_row><set_logfile>Y</set_logfile>",
    );
    assert_eq!(o.cfg, json!({ "script": "echo ${A}", "dir": "/tmp" }));
    assert!(o.each);
    assert_eq!(o.found.len(), 1);
    let o = run(shell, "<filename>run.sh</filename>");
    assert_eq!(o.cfg, json!({ "file": "run.sh" }));
    assert!(run(shell, "").abandoned.is_some());
    assert!(
        run(shell, "<insertScript>Y</insertScript><script> </script>")
            .abandoned
            .is_some()
    );
    assert!(
        run(shell, "<filename>a</filename><argument0>x</argument0>")
            .abandoned
            .is_some()
    );
    assert!(
        run(
            shell,
            "<filename>a</filename><arg_from_previous>Y</arg_from_previous>"
        )
        .abandoned
        .is_some()
    );
}
