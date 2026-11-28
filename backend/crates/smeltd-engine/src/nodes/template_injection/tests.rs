//! Tests of `template_injection`, run end to end through
//! [`crate::run_with`] with real template files.

use std::path::{Path, PathBuf};

use serde_json::json;
use tokio_util::sync::CancellationToken;

use super::*;
use crate::nodes::testing::config;
use crate::registry::{Registry, test_steps};
use crate::{RunContext, RunReport, RunStatus};

/// A fresh temp folder for one test.
fn dir(name: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!("smeltd-inject-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).expect("dir");
    d
}

/// Template: `g` generates records with no `limit` and no fields (filled
/// in), `c` adds a constant from `TAG`, `out` hands them back.
fn template(d: &Path) {
    std::fs::write(
        d.join("t.pipeline.yaml"),
        "apiVersion: smeltd/v1\nkind: Pipeline\nname: t\nparams: { TAG: { type: string, default: x } }\nnodes:\n  - { id: g, type: generate_records }\n  - { id: c, type: add_constants, fields: [{ name: tag, value: '${TAG}' }] }\n  - { id: out, type: sub_pipeline_output }\nlinks: [{ from: g, to: c }, { from: c, to: out }]\n",
    )
    .expect("write");
}

/// Metadata grid: two fields `name`, `value`, records as given.
fn grid(rows: &str) -> String {
    format!(
        "{{ id: m, type: data_grid, fields: [{{ name: name }}, {{ name: value }}, {{ name: n, type: integer }}], rows: {rows} }}"
    )
}

/// Runs the parent pipeline YAML (nodes, links) from folder `d`.
async fn run(d: &Path, nodes: &str, links: &str) -> RunReport {
    let mut r = Registry::builtin();
    test_steps::register(&mut r);
    test_steps::register_extra(&mut r);
    let def = smeltd_spec::Definition::parse(&format!(
        "apiVersion: smeltd/v1\nkind: Pipeline\nname: p\nnodes: {nodes}\nlinks: {links}\n"
    ))
    .expect("parses");
    let ctx = RunContext::new()
        .with_process_env(std::iter::empty::<(String, String)>())
        .with_definition_dir(d);
    crate::run_with(&r, &def, &ctx, &CancellationToken::new())
        .await
        .expect("run")
}

/// The records fill in the limit and the fields; params read the first
/// record; the template's records come out, its steps show under the node,
/// and the saved file holds the filled-in template with `${` kept literal.
#[tokio::test]
async fn fills_in_saves_and_runs() {
    let d = dir("ok");
    template(&d);
    let r = run(
        &d,
        &format!(
            "[{}, {{ id: i, type: template_injection, template: t.pipeline.yaml, save_to: filled.pipeline.yaml, params: {{ TAG: {{ field: name }} }}, inject: [{{ node: g, key: limit, field: n }}, {{ node: g, key: fields, each: {{ name: name, value: value }} }}] }}, {{ id: k, type: keep }}]",
            grid("[[a, '1', 3], [b, '$${secret:X}', null]]")
        ),
        "[{ from: m, to: i }, { from: i, to: k }]",
    )
    .await;
    assert_eq!(r.status, RunStatus::Succeeded, "{r:?}");
    assert_eq!(r.steps[1].records_in, 2);
    assert_eq!(r.steps[1].records_out, 3);
    assert_eq!(r.steps[2].records_in, 3);
    let kids = r.steps[1].children.as_ref().expect("children");
    let ids: Vec<_> = kids.iter().map(|s| s.id.as_str()).collect();
    assert_eq!(ids, ["g", "c", "out"]);
    let saved = std::fs::read_to_string(d.join("filled.pipeline.yaml")).expect("saved");
    assert!(saved.contains("limit: 3"), "{saved}");
    assert!(saved.contains("$${secret:X}"), "{saved}");
    let again = smeltd_spec::Definition::from_yaml(&saved).expect("saved file reads back");
    assert_eq!(again.name(), "t");
}

/// Without records the template runs as written, here refused because a
/// required setting stays empty; `run: false` only saves.
#[tokio::test]
async fn empty_input_and_save_only() {
    let d = dir("empty");
    template(&d);
    let r = run(
        &d,
        "[{ id: m, type: data_grid, fields: [{ name: n }], rows: [] }, { id: i, type: template_injection, template: t.pipeline.yaml }]",
        "[{ from: m, to: i }]",
    )
    .await;
    assert_eq!(r.status, RunStatus::Failed);
    let e = r.steps[1].error.as_ref().expect("error");
    assert!(
        e.summary
            .starts_with("Pipeline \"t.pipeline.yaml\" can't run:"),
        "{e:?}"
    );
    let r = run(
        &d,
        &format!(
            "[{}, {{ id: i, type: template_injection, template: t.pipeline.yaml, run: false, save_to: only.pipeline.yaml, inject: [{{ node: g, key: limit, field: n }}] }}]",
            grid("[[a, b, 7]]")
        ),
        "[{ from: m, to: i }]",
    )
    .await;
    assert_eq!(r.status, RunStatus::Succeeded, "{r:?}");
    assert!(r.steps[1].children.is_none());
    let saved = std::fs::read_to_string(d.join("only.pipeline.yaml")).expect("saved");
    assert!(saved.contains("limit: 7"), "{saved}");
}

/// A missing template, an unknown node, a failing template node and an
/// unwritable save file fail the node with words that say which.
#[tokio::test]
async fn failures() {
    let d = dir("fail");
    template(&d);
    let one = grid("[[a, b, 1]]");
    let fail = |r: &RunReport| {
        assert_eq!(r.status, RunStatus::Failed, "{r:?}");
        r.steps[1].error.clone().expect("error").summary
    };
    let r = run(
        &d,
        &format!("[{one}, {{ id: i, type: template_injection, template: gone.pipeline.yaml }}]"),
        "[{ from: m, to: i }]",
    )
    .await;
    assert!(
        fail(&r).starts_with("Can't read the pipeline file \"gone.pipeline.yaml\""),
        "{r:?}"
    );
    let r = run(
        &d,
        &format!(
            "[{one}, {{ id: i, type: template_injection, template: t.pipeline.yaml, inject: [{{ node: z, key: limit, field: n }}] }}]"
        ),
        "[{ from: m, to: i }]",
    )
    .await;
    assert_eq!(fail(&r), "The template has no node \"z\".");
    std::fs::write(
        d.join("bad.pipeline.yaml"),
        "apiVersion: smeltd/v1\nkind: Pipeline\nname: b\nnodes:\n  - { id: g, type: generate_records, limit: 1, fields: [{ name: x, value: a }] }\n  - { id: f, type: fail }\nlinks: [{ from: g, to: f }]\n",
    )
    .expect("write");
    let r = run(
        &d,
        &format!("[{one}, {{ id: i, type: template_injection, template: bad.pipeline.yaml }}]"),
        "[{ from: m, to: i }]",
    )
    .await;
    assert!(
        fail(&r).starts_with("Template \"bad.pipeline.yaml\" failed:"),
        "{r:?}"
    );
    let r = run(
        &d,
        &format!(
            "[{one}, {{ id: i, type: template_injection, template: t.pipeline.yaml, save_to: no/such/dir/x.yaml, inject: [{{ node: g, key: limit, field: n }}] }}]"
        ),
        "[{ from: m, to: i }]",
    )
    .await;
    assert!(
        fail(&r).starts_with("Can't save the filled-in template to \"no/such/dir/x.yaml\""),
        "{r:?}"
    );
}

/// Bad configs are refused when built.
#[test]
fn build_errors() {
    let bad = |v: serde_json::Value| {
        TemplateInjection::build(config(v))
            .map(|_| ())
            .expect_err("bad")
            .summary
    };
    assert_eq!(
        bad(json!({ "template": " " })),
        "Say which template pipeline file to fill in."
    );
    assert_eq!(
        bad(json!({ "template": "t", "save_to": "" })),
        "Say which file to save the template to."
    );
    assert!(bad(json!({ "template": "t", "run": false })).starts_with("With \"run: false\""));
    assert_eq!(
        bad(json!({ "template": "t", "inject": [{ "node": "", "key": "k", "field": "f" }] })),
        "Say which node of the template to fill in."
    );
    assert!(!bad(json!({ "template": "t", "params": { "run.id": 1 } })).is_empty());
    TemplateInjection::build(config(json!({ "template": "t" }))).expect("minimal config");
}

/// Unknown keys are refused; the schema stays as reviewed.
#[test]
fn config_schema() {
    let r = Registry::builtin();
    let cfg = serde_json::from_value(json!({ "template": "a", "nope": 1 })).expect("map");
    assert!(
        r.check_node_config("i", "template_injection", &cfg)
            .is_err()
    );
    insta::assert_json_snapshot!(schemars::schema_for!(TemplateInjectionConfig));
}

/// Cancelling the run while the template runs stops it, and the node
/// reports cancelled rather than failed.
#[tokio::test]
async fn cancel_reaches_the_template() {
    let d = dir("cancel");
    template(&d);
    let def = smeltd_spec::Definition::parse(&format!(
        "apiVersion: smeltd/v1\nkind: Pipeline\nname: p\nnodes:\n  - {}\n  - {{ id: i, type: template_injection, template: t.pipeline.yaml, inject: [{{ node: g, key: limit, field: n }}, {{ node: g, key: fields, each: {{ name: name }} }}] }}\nlinks: [{{ from: m, to: i }}]\n",
        grid("[[a, b, 1000000000000]]")
    ))
    .expect("parses");
    let ctx = RunContext::new()
        .with_process_env(std::iter::empty::<(String, String)>())
        .with_definition_dir(&d);
    let cancel = CancellationToken::new();
    let stop = cancel.clone();
    tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        stop.cancel();
    });
    let r = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        crate::run_with(&Registry::builtin(), &def, &ctx, &cancel),
    )
    .await
    .expect("stops quickly")
    .expect("run");
    assert_eq!(r.status, RunStatus::Cancelled, "{r:?}");
    assert_eq!(r.steps[1].status, crate::StepStatus::Cancelled);
}
