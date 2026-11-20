//! Tests of [`preview`]: real executor, built-in and fake nodes.

use arrow_array::Array;

use super::*;
use crate::registry::test_steps;

/// Built-in registry plus the fake test nodes.
fn registry() -> Registry {
    let mut r = Registry::builtin();
    test_steps::register(&mut r);
    test_steps::register_extra(&mut r);
    r
}

/// Pipeline document with the given `nodes:` and `links:` blocks.
fn pipeline(nodes: &str, links: &str) -> Definition {
    Definition::parse(&format!(
        "apiVersion: smeltd/v1\nkind: Pipeline\nname: p\nnodes: {nodes}\nlinks: {links}\n"
    ))
    .expect("fixture parses")
}

/// Request for `limit` records of `node`'s main output.
fn req(node: &str, limit: usize) -> PreviewRequest {
    PreviewRequest {
        node: node.into(),
        port: None,
        errors: false,
        limit,
    }
}

/// Runs a preview with a quiet context and a fresh cancel token.
async fn go(def: &Definition, req: &PreviewRequest) -> Result<Preview> {
    let ctx = RunContext::new().with_process_env(std::iter::empty::<(String, String)>());
    preview(&registry(), def, &ctx, req, &CancellationToken::new()).await
}

/// Generator, pass-through and a file sink that must never run.
fn three(limit: u64) -> Definition {
    pipeline(
        &format!(
            "[{{ id: gen, type: generate_records, limit: {limit}, fields: [{{ name: x, value: hi }}] }},
              {{ id: mid, type: echo }},
              {{ id: out, type: fail }}]"
        ),
        "[{ from: gen, to: mid }, { from: mid, to: out }]",
    )
}

/// The preview stops at `limit` records and runs only the upstream nodes.
#[tokio::test]
async fn stops_at_limit_and_skips_downstream() {
    let p = go(&three(10_000_000), &req("mid", 10))
        .await
        .expect("preview");
    assert_eq!(p.rows(), 10);
    assert!(!p.complete);
    assert!(!p.cancelled);
    let ids: Vec<_> = p.steps.iter().map(|s| s.id.as_str()).collect();
    assert_eq!(ids, ["gen", "mid"], "the failing sink never runs");
    assert!(p.failure().is_none());
    assert!(
        p.steps[0].records_out < 10_000_000,
        "the source stopped early"
    );
}

/// A short output is shown whole and marked complete.
#[tokio::test]
async fn short_output_is_complete() {
    let p = go(&three(3), &req("gen", 50)).await.expect("preview");
    assert_eq!(p.rows(), 3);
    assert!(p.complete);
    assert_eq!(p.steps.len(), 1);
    assert_eq!(p.steps[0].status, StepStatus::Succeeded);
    let col = p.batches[0].column(0);
    assert_eq!(col.len(), 3);
}

/// A batch bigger than what's left is sliced to fit.
#[tokio::test]
async fn slices_the_last_batch() {
    let p = go(&three(20_000), &req("gen", 8_200))
        .await
        .expect("preview");
    assert_eq!(p.rows(), 8_200);
    assert_eq!(p.batches.last().map(RecordBatch::num_rows), Some(8));
}

/// A limit of zero shows the fields with no records.
#[tokio::test]
async fn zero_limit() {
    let p = go(&three(5), &req("gen", 0)).await.expect("preview");
    assert_eq!(p.rows(), 0);
    assert!(!p.complete);
}

/// Unknown node, workflow and bad port choices are definition errors.
#[tokio::test]
async fn rejects_bad_requests() {
    let summary = |r: Result<Preview>| match r {
        Err(Error::InvalidDefinition(ds)) => ds.iter().next().expect("one").summary.clone(),
        other => panic!("expected an invalid definition, got {other:?}"),
    };
    let msg = summary(go(&three(1), &req("midd", 1)).await);
    assert_eq!(msg, "There is no node \"midd\". Did you mean \"mid\"?");

    let wf = Definition::parse(
        "apiVersion: smeltd/v1\nkind: Workflow\nname: w\ntasks: [{ id: s, type: start }]\n",
    )
    .expect("wf");
    assert!(summary(go(&wf, &req("s", 1)).await).starts_with("Only pipelines"));

    let branch = pipeline("[{ id: b, type: branch }]", "[]");
    assert!(
        summary(go(&branch, &req("b", 1)).await).contains("Pick one with --port: \"yes\", \"no\"")
    );
    let bad_port = PreviewRequest {
        port: Some("yess".into()),
        ..req("b", 1)
    };
    assert_eq!(
        summary(go(&branch, &bad_port).await),
        "Node \"b\" has no output \"yess\". Did you mean \"yes\"?"
    );
    let single = PreviewRequest {
        port: Some("x".into()),
        ..req("gen", 1)
    };
    assert!(summary(go(&three(1), &single).await).ends_with("Remove --port."));
    let both = PreviewRequest {
        errors: true,
        ..single
    };
    assert!(summary(go(&three(1), &both).await).starts_with("Pick a port or"));

    let broken = pipeline("[{ id: g, type: generate_records }]", "[]");
    assert!(matches!(
        go(&broken, &req("g", 1)).await,
        Err(Error::InvalidDefinition(_))
    ));
}

/// A named port is previewed when picked.
#[tokio::test]
async fn previews_a_port() {
    let def = pipeline(
        "[{ id: gen, type: generate_records, limit: 4 }, { id: r, type: route, ports: [a, b] }]",
        "[{ from: gen, to: r }]",
    );
    let p = go(
        &def,
        &PreviewRequest {
            port: Some("b".into()),
            ..req("r", 10)
        },
    )
    .await
    .expect("preview");
    assert_eq!(p.rows(), 4);
    assert!(p.complete);
}

/// `errors` shows the records the node rejects, with the error fields.
#[tokio::test]
async fn previews_rejected_records() {
    let def = pipeline(
        "[{ id: gen, type: generate_records, limit: 6, fields: [{ name: x, value: hi }] }, { id: odd, type: reject_odd }]",
        "[{ from: gen, to: odd }]",
    );
    let p = go(
        &def,
        &PreviewRequest {
            errors: true,
            ..req("odd", 10)
        },
    )
    .await
    .expect("preview");
    assert_eq!(p.rows(), 3);
    let schema = p.batches[0].schema();
    assert!(
        schema
            .field_with_name(crate::pipeline::ERROR_MESSAGE)
            .is_ok()
    );
}

/// A failing upstream node is reported, not an error of the preview.
#[tokio::test]
async fn reports_failures() {
    let def = pipeline(
        "[{ id: gen, type: generate_records, limit: 2 }, { id: f, type: fail }]",
        "[{ from: gen, to: f }]",
    );
    let p = go(&def, &req("f", 10)).await.expect("preview");
    assert!(p.failure().is_some());
}

/// Info streams and the nodes feeding them run too.
#[tokio::test]
async fn runs_info_streams() {
    let def = pipeline(
        "[{ id: a, type: generate_records, limit: 2 }, { id: b, type: generate_records, limit: 3 },
          { id: l, type: lookup }, { id: other, type: echo }]",
        "[{ from: a, to: l }, { from: b, to: l, input: lookup }, { from: b, to: other }]",
    );
    let p = go(&def, &req("l", 10)).await.expect("preview");
    let ids: Vec<_> = p.steps.iter().map(|s| s.id.as_str()).collect();
    assert_eq!(ids, ["a", "b", "l"]);
}

/// The caller's token cancels the preview.
#[tokio::test]
async fn caller_cancels() {
    let cancel = CancellationToken::new();
    cancel.cancel();
    let ctx = RunContext::new();
    let p = preview(
        &registry(),
        &three(100_000_000),
        &ctx,
        &req("mid", 10),
        &cancel,
    )
    .await
    .expect("preview");
    assert!(p.cancelled);
}
