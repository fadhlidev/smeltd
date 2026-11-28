//! End-to-end tests of [`run_with`]: real executor, fake and built-in nodes.

use std::time::Duration;

use super::*;
use crate::registry::test_steps;

/// Parses YAML without checks, so tests can hand broken graphs to `run`.
fn raw(src: &str) -> Definition {
    Definition::parse(src).expect("fixture parses")
}

/// Pipeline document with the given `nodes:` and `links:` blocks.
fn pipeline(nodes: &str, links: &str) -> Definition {
    raw(&format!(
        "apiVersion: smeltd/v1\nkind: Pipeline\nname: p\nnodes: {nodes}\nlinks: {links}\n"
    ))
}

/// Built-in registry plus the fake test nodes.
fn registry() -> Registry {
    let mut r = Registry::builtin();
    test_steps::register(&mut r);
    test_steps::register_extra(&mut r);
    r
}

/// Runs `def` with [`registry`] and a fresh cancel token.
async fn go(def: &Definition) -> Result<RunReport> {
    run_with(&registry(), def, &quiet(), &CancellationToken::new()).await
}

/// Run context without process environment variables, so tests don't depend
/// on the machine.
fn quiet() -> RunContext {
    RunContext::new().with_process_env(std::iter::empty::<(String, String)>())
}

/// Records flow source to sink through a pass-through, and every step counts them.
#[tokio::test]
async fn moves_records_through_the_graph() {
    let def = pipeline(
        "[{ id: gen, type: generate_records, limit: 20000, fields: [{ name: x, value: hi }] },
          { id: mid, type: echo },
          { id: log, type: write_to_log, level: debug }]",
        "[{ from: gen, to: mid }, { from: mid, to: log }]",
    );
    let report = go(&def).await.expect("run");
    assert_eq!(report.status, RunStatus::Succeeded);
    assert_eq!((report.name.as_str(), report.kind), ("p", "pipeline"));
    let counts: Vec<_> = report
        .steps
        .iter()
        .map(|s| (s.id.as_str(), s.status, s.records_in, s.records_out))
        .collect();
    assert_eq!(
        counts,
        [
            ("gen", StepStatus::Succeeded, 0, 20000),
            ("mid", StepStatus::Succeeded, 20000, 20000),
            ("log", StepStatus::Succeeded, 20000, 0),
        ]
    );
    assert!(report.first_error().is_none());
}

/// A node with two downstream links sends every batch to both.
#[tokio::test]
async fn fans_out() {
    let def = pipeline(
        "[{ id: gen, type: generate_records, limit: 5 }, { id: a, type: echo }, { id: b, type: echo }]",
        "[{ from: gen, to: a }, { from: gen, to: b }]",
    );
    let report = go(&def).await.expect("run");
    let ins: Vec<u64> = report.steps.iter().map(|s| s.records_in).collect();
    assert_eq!(ins, [0, 5, 5]);
    assert_eq!(report.steps[0].records_out, 5, "counted once per batch");
}

/// With `movement: distribute` each batch goes to one link only.
#[tokio::test]
async fn distributes_between_links() {
    let def = pipeline(
        "[{ id: gen, type: generate_records, limit: 40000, movement: distribute },
          { id: a, type: echo }, { id: b, type: echo }]",
        "[{ from: gen, to: a }, { from: gen, to: b }]",
    );
    let report = go(&def).await.expect("run");
    let ins: Vec<u64> = report.steps.iter().map(|s| s.records_in).collect();
    assert_eq!(ins[1] + ins[2], 40000, "every record handled once");
    assert!(ins[1] > 0 && ins[2] > 0, "both links used: {ins:?}");
}

/// Copies share their input, so each record is handled once, and the report
/// sums every copy.
#[tokio::test]
async fn copies_share_the_input() {
    let def = pipeline(
        "[{ id: gen, type: generate_records, limit: 100000 },
          { id: mid, type: echo, copies: 4 },
          { id: log, type: write_to_log, level: debug }]",
        "[{ from: gen, to: mid }, { from: mid, to: log }]",
    );
    let report = go(&def).await.expect("run");
    assert_eq!(report.status, RunStatus::Succeeded);
    let mid = &report.steps[1];
    assert_eq!((mid.records_in, mid.records_out), (100_000, 100_000));
    assert_eq!(report.steps[2].records_in, 100_000);
    for s in &report.steps {
        assert!(s.records_per_sec > 0.0, "{}: {}", s.id, s.records_per_sec);
    }
}

/// With `partition_by` every record still reaches one copy once; a missing
/// key field fails the node, not the run silently.
#[tokio::test]
async fn partitioned_copies_keep_every_record() {
    let def = pipeline(
        "[{ id: gen, type: generate_records, limit: 30000 },
          { id: seq, type: add_sequence, field: id },
          { id: key, type: calculator, fields: [{ name: k, op: rem, a: id, value: 7 }] },
          { id: mid, type: echo, copies: 4, partition_by: [k] },
          { id: log, type: write_to_log, level: debug }]",
        "[{ from: gen, to: seq }, { from: seq, to: key }, { from: key, to: mid }, { from: mid, to: log }]",
    );
    let report = go(&def).await.expect("run");
    assert_eq!(
        report.status,
        RunStatus::Succeeded,
        "{:?}",
        report.first_error()
    );
    let mid = &report.steps[3];
    assert_eq!((mid.records_in, mid.records_out), (30_000, 30_000));
    assert_eq!(report.steps[4].records_in, 30_000);

    let def = pipeline(
        "[{ id: gen, type: generate_records, limit: 10 },
          { id: mid, type: echo, copies: 2, partition_by: [nope] }]",
        "[{ from: gen, to: mid }]",
    );
    let report = go(&def).await.expect("run");
    assert_eq!(report.status, RunStatus::Failed);
    let err = report.first_error().expect("error");
    assert_eq!(err.location.step.as_deref(), Some("mid"));
    assert!(err.summary.contains("\"nope\""), "{}", err.summary);
}

/// One failing copy fails the node and the run.
#[tokio::test]
async fn failing_copy_fails_the_node() {
    let r = registry();
    let def = pipeline(
        "[{ id: gen, type: generate_records, limit: 10 }, { id: bad, type: fail, copies: 3 }]",
        "[{ from: gen, to: bad }]",
    );
    let report = run_with(&r, &def, &quiet(), &CancellationToken::new())
        .await
        .expect("run");
    assert_eq!(report.steps[1].status, StepStatus::Failed);
    assert_eq!(report.status, RunStatus::Failed);
}

/// Rejected records leave through the error link with their error fields;
/// the rest go on as normal and the run succeeds.
#[tokio::test]
async fn error_link_catches_rejected_records() {
    let r = registry();
    let def = pipeline(
        "[{ id: gen, type: generate_records, limit: 10, fields: [{ name: x, value: hi }] },
          { id: check, type: reject_odd, copies: 2 },
          { id: good, type: echo }, { id: bad, type: echo }]",
        "[{ from: gen, to: check }, { from: check, to: good },
          { from: check, to: bad, kind: error }]",
    );
    let report = run_with(&r, &def, &quiet(), &CancellationToken::new())
        .await
        .expect("run");
    assert_eq!(
        report.status,
        RunStatus::Succeeded,
        "{:?}",
        report.first_error()
    );
    let check = &report.steps[1];
    assert_eq!(
        (check.records_in, check.records_out, check.records_error),
        (10, 5, 5)
    );
    assert_eq!(report.steps[2].records_in, 5);
    assert_eq!(report.steps[3].records_in, 5);
}

/// Without an error link a rejected record fails the node and the run.
#[tokio::test]
async fn rejection_without_error_link_fails_the_run() {
    let r = registry();
    let def = pipeline(
        "[{ id: gen, type: generate_records, limit: 10 }, { id: check, type: reject_odd },
          { id: good, type: echo }]",
        "[{ from: gen, to: check }, { from: check, to: good }]",
    );
    let report = run_with(&r, &def, &quiet(), &CancellationToken::new())
        .await
        .expect("run");
    assert_eq!(report.status, RunStatus::Failed);
    let err = report.first_error().expect("error");
    assert_eq!(err.location.step.as_deref(), Some("check"));
    assert!(
        err.summary.starts_with("5 records failed"),
        "{}",
        err.summary
    );
}

/// Every copy of a node gets the whole info stream, while main records are
/// split between copies.
#[tokio::test]
async fn info_stream_reaches_every_copy() {
    let def = pipeline(
        "[{ id: main, type: generate_records, limit: 2 }, { id: info, type: generate_records, limit: 3 },
          { id: look, type: lookup, copies: 2 }, { id: end, type: echo }]",
        "[{ from: main, to: look }, { from: info, to: look, input: lookup },
          { from: look, to: end }]",
    );
    let report = go(&def).await.expect("run");
    assert_eq!(
        report.status,
        RunStatus::Succeeded,
        "{:?}",
        report.first_error()
    );
    let look = &report.steps[2];
    // 2 main + 3 info for each of the 2 copies.
    assert_eq!(look.records_in, 2 + 3 * 2);
    // One main batch of 2 rows, answered by one copy: 2 + 3.
    assert_eq!(report.steps[3].records_in, 5);
}

/// A node without the info input linked reads it as empty.
#[tokio::test]
async fn unlinked_info_stream_is_empty() {
    let def = pipeline(
        "[{ id: main, type: generate_records, limit: 2 }, { id: look, type: lookup }, { id: end, type: echo }]",
        "[{ from: main, to: look }, { from: look, to: end }]",
    );
    let report = go(&def).await.expect("run");
    assert_eq!(report.steps[2].records_in, 2);
}

/// Ports named in the config route records to the links that pick them.
#[tokio::test]
async fn routes_by_configured_port() {
    let def = pipeline(
        "[{ id: gen, type: generate_records, limit: 4 }, { id: sw, type: route, ports: [a, b] },
          { id: x, type: echo }, { id: y, type: echo }]",
        "[{ from: gen, to: sw }, { from: sw, to: x, port: a }, { from: sw, to: y, port: b }]",
    );
    let report = go(&def).await.expect("run");
    assert_eq!(
        report.status,
        RunStatus::Succeeded,
        "{:?}",
        report.first_error()
    );
    assert_eq!(
        (report.steps[2].records_in, report.steps[3].records_in),
        (4, 4)
    );
}

/// Two upstream nodes feed one input; it ends once both are done.
#[tokio::test]
async fn fans_in() {
    let def = pipeline(
        "[{ id: a, type: generate_records, limit: 3 }, { id: b, type: generate_records, limit: 4 },
          { id: c, type: echo }]",
        "[{ from: a, to: c }, { from: b, to: c }]",
    );
    let report = go(&def).await.expect("run");
    assert_eq!(report.steps[2].records_in, 7);
}

/// A failing node fails the run, cancels the rest, and carries a located error.
#[tokio::test]
async fn failure_cancels_the_rest() {
    let r = registry();
    let def = pipeline(
        "[{ id: gen, type: generate_records, limit: 18446744073709551615 },
          { id: bad, type: fail }, { id: slow, type: echo }]",
        "[{ from: gen, to: bad }, { from: gen, to: slow }]",
    );
    let report = run_with(&r, &def, &quiet(), &CancellationToken::new())
        .await
        .expect("run");
    assert_eq!(report.status, RunStatus::Failed);
    let bad = &report.steps[1];
    assert_eq!(bad.status, StepStatus::Failed);
    let err = report.first_error().expect("error");
    assert_eq!(err.summary, "This node always fails.");
    assert_eq!(err.location.step.as_deref(), Some("bad"));
    assert_eq!(report.steps[0].status, StepStatus::Cancelled);
}

/// Cancelling from outside stops an endless run and reports `cancelled`.
#[tokio::test]
async fn cancels_on_request() {
    let def = pipeline(
        "[{ id: gen, type: generate_records, limit: 18446744073709551615 }, { id: e, type: echo }]",
        "[{ from: gen, to: e }]",
    );
    let cancel = CancellationToken::new();
    let stopper = cancel.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(20)).await;
        stopper.cancel();
    });
    let report = run_with(&registry(), &def, &quiet(), &cancel)
        .await
        .expect("run");
    assert_eq!(report.status, RunStatus::Cancelled);
    assert!(
        report
            .steps
            .iter()
            .all(|s| s.status == StepStatus::Cancelled)
    );
}

/// The convenience entry point uses the built-in nodes.
#[tokio::test]
async fn runs_with_builtins() {
    let def = pipeline(
        "[{ id: g, type: generate_records, limit: 1 }, { id: l, type: write_to_log }]",
        "[{ from: g, to: l }]",
    );
    assert_eq!(run(&def).await.expect("run").steps[1].records_in, 1);
}

/// Workflows run through the same entry point.
#[tokio::test]
async fn runs_workflows() {
    let def =
        raw("apiVersion: smeltd/v1\nkind: Workflow\nname: w\ntasks: [{ id: s, type: start }]\n");
    let r = go(&def).await.expect("run");
    assert_eq!((r.kind, r.status), ("workflow", RunStatus::Succeeded));
    assert_eq!(r.steps[0].runs, Some(1));
}

/// A definition with zero steps can't run.
#[tokio::test]
async fn rejects_empty_definition() {
    let err = go(&pipeline("[]", "[]")).await.expect_err("empty");
    assert!(
        err.to_string().starts_with("There is nothing to run"),
        "{err}"
    );
}

/// `run` checks structure and configs even if the caller skipped loading.
#[tokio::test]
async fn checks_before_running() {
    let dup = pipeline("[{ id: a, type: echo }, { id: a, type: echo }]", "[]");
    assert!(matches!(go(&dup).await, Err(Error::InvalidDefinition(_))));
    let bad = pipeline("[{ id: a, type: generate_records }]", "[]");
    let Err(Error::InvalidDefinition(ds)) = go(&bad).await else {
        panic!("config error expected");
    };
    let d = ds.iter().next().expect("one problem");
    assert_eq!(d.summary, "Node \"a\": Missing \"limit\".");
}

/// Pipeline with a `ROWS` integer parameter feeding the generator's limit.
fn with_rows_param(param: &str) -> Definition {
    raw(&format!(
        "apiVersion: smeltd/v1\nkind: Pipeline\nname: p\nparams:\n  ROWS: {param}\n\
         nodes:\n  - {{ id: g, type: generate_records, limit: '${{ROWS}}' }}\n  - {{ id: l, type: write_to_log }}\n\
         links: [{{ from: g, to: l }}]\n"
    ))
}

/// `${NAME}` in a config takes the parameter's default, or the value given
/// for the run, converted to the declared type.
#[tokio::test]
async fn expands_variables_in_configs() {
    let def = with_rows_param("{ type: integer, default: 3 }");
    let report = go(&def).await.expect("run");
    assert_eq!(report.steps[1].records_in, 3);
    let ctx = quiet().with_params([("ROWS".to_owned(), serde_json::json!("7"))]);
    let report = run_with(&registry(), &def, &ctx, &CancellationToken::new())
        .await
        .expect("run");
    assert_eq!(report.steps[1].records_in, 7);
    assert_eq!(report.run_id, ctx.run_id);
}

/// A secret that doesn't fit a config is reported at its key, but its value
/// never appears in the problem.
#[tokio::test]
async fn hides_secret_values_in_problems() {
    let def = raw(
        "apiVersion: smeltd/v1\nkind: Pipeline\nname: p\nnodes:\n  - { id: g, type: generate_records, limit: '${secret:N}' }\n",
    );
    let ctx = quiet().with_secrets(crate::secrets::Secrets::new(
        [("SMELTD_SECRET_N".to_owned(), "s3cr3t-value".to_owned())],
        None,
    ));
    let Err(Error::InvalidDefinition(ds)) =
        run_with(&registry(), &def, &ctx, &CancellationToken::new()).await
    else {
        panic!("bad limit expected");
    };
    let text = format!("{ds:?}");
    assert!(!text.contains("s3cr3t-value"), "{text}");
    assert!(
        text.contains("nodes[0].limit") || text.contains("limit"),
        "{text}"
    );
}

/// A value that doesn't fit the config after expansion is reported at its key.
#[tokio::test]
async fn checks_configs_after_expansion() {
    let def = with_rows_param("{ type: integer, required: true }");
    let Err(Error::InvalidDefinition(ds)) = go(&def).await else {
        panic!("missing required param expected");
    };
    let d = ds.first_error().expect("error");
    assert!(d.summary.contains("\"ROWS\" is required"), "{}", d.summary);
    let def = with_rows_param("'-1'");
    let Err(Error::InvalidDefinition(ds)) = go(&def).await else {
        panic!("bad limit expected");
    };
    let d = ds.first_error().expect("error");
    assert_eq!(
        d.location.path.as_ref().map(ToString::to_string).as_deref(),
        Some("nodes[0].limit")
    );
}

/// A reference nobody gives a value fails before anything runs.
#[tokio::test]
async fn unknown_variable_fails_the_run() {
    let def = pipeline("[{ id: l, type: write_to_log, level: '${LEVEL}' }]", "[]");
    let Err(Error::InvalidDefinition(ds)) = go(&def).await else {
        panic!("missing variable expected");
    };
    let d = ds.first_error().expect("error");
    assert!(
        d.summary
            .starts_with("Node \"l\": \"${LEVEL}\" has no value."),
        "{}",
        d.summary
    );
    assert_eq!(
        d.location.path.as_ref().map(ToString::to_string).as_deref(),
        Some("nodes[0].level")
    );
}

/// Runs `def` on a fresh current-thread runtime while capturing logs at
/// `level` (see [`crate::test_log`]).
fn logged(def: &Definition, ctx: &RunContext, level: tracing::Level) -> Vec<serde_json::Value> {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime");
    let (report, lines) = crate::test_log::capture(level, || {
        rt.block_on(run_with(&registry(), def, ctx, &CancellationToken::new()))
    });
    report.expect("run");
    lines
}

/// Log lines whose message is `msg`.
fn with_message<'a>(lines: &'a [serde_json::Value], msg: &str) -> Vec<&'a serde_json::Value> {
    lines
        .iter()
        .filter(|l| l["fields"]["message"] == msg)
        .collect()
}

/// Every node logs one `node finished` line with its counters, and lines a
/// node writes carry its step id in the `node` span, under the run's span.
#[test]
fn logs_each_node() {
    let def = pipeline(
        "[{ id: gen, type: generate_records, limit: 3, fields: [{ name: v, value: x }] },
          { id: log, type: write_to_log }]",
        "[{ from: gen, to: log }]",
    );
    let lines = logged(&def, &quiet(), tracing::Level::INFO);
    let done = with_message(&lines, "node finished");
    assert_eq!(done.len(), 2, "{lines:?}");
    assert_eq!(done[0]["level"], "INFO");
    assert_eq!(done[0]["fields"]["step"], "gen");
    assert_eq!(done[0]["fields"]["type"], "generate_records");
    assert_eq!(done[0]["fields"]["status"], "succeeded");
    assert_eq!(done[0]["fields"]["records_out"], 3);
    assert_eq!(done[1]["fields"]["records_in"], 3);
    assert!(done[1]["span"]["run_id"].is_string(), "{:?}", done[1]);
    let written = with_message(&lines, "v=x");
    assert_eq!(written.len(), 3, "{lines:?}");
    assert_eq!(written[0]["span"]["step"], "log");
    assert_eq!(written[0]["span"]["type"], "write_to_log");
    assert_eq!(written[0]["span"]["copy"], 0);
    assert_eq!(written[0]["spans"][0]["name"], "run");
    assert!(with_message(&lines, "batch sent").is_empty());
}

/// `trace` adds one line per batch moved, never one per record, inside the
/// node's span (so `[node{step=gen}]=trace` filters reach one node).
#[test]
fn traces_batches_per_node() {
    let def = pipeline(
        "[{ id: gen, type: generate_records, limit: 20000 }, { id: mid, type: echo }]",
        "[{ from: gen, to: mid }]",
    );
    let lines = logged(&def, &quiet(), tracing::Level::TRACE);
    let sent = with_message(&lines, "batch sent");
    assert_eq!(sent.len(), 3, "{lines:?}");
    assert_eq!(sent[0]["fields"]["records"], 8192);
    assert!(sent.iter().all(|l| l["span"]["step"] == "gen"));
    let got = with_message(&lines, "batch received");
    assert_eq!(got.len(), 3);
    assert!(got.iter().all(|l| l["span"]["step"] == "mid"));
    let info = logged(&def, &quiet(), tracing::Level::DEBUG);
    assert!(with_message(&info, "batch sent").is_empty());
}

/// A failed node logs at error level with its problem, secrets masked.
#[test]
fn logs_failures_without_secrets() {
    let def = pipeline(
        "[{ id: gen, type: generate_records, limit: 1, fields: [{ name: p, value: '${secret:PW}' }] },
          { id: bad, type: fail }]",
        "[{ from: gen, to: bad }]",
    );
    let ctx = quiet().with_secrets(crate::secrets::Secrets::new(
        [("SMELTD_SECRET_PW".to_owned(), "always".to_owned())],
        None,
    ));
    let lines = logged(&def, &ctx, tracing::Level::INFO);
    let bad: Vec<_> = with_message(&lines, "node finished")
        .into_iter()
        .filter(|l| l["fields"]["step"] == "bad")
        .collect();
    assert_eq!(bad.len(), 1, "{lines:?}");
    assert_eq!(bad[0]["level"], "ERROR");
    assert_eq!(bad[0]["fields"]["status"], "failed");
    let problem = bad[0]["fields"]["problem"].as_str().expect("problem");
    assert!(problem.contains("***"), "{problem}");
    assert_eq!(problem, "This node *** fails.");
}

/// A pipeline run on its own starts with an empty result; what it keeps is
/// dropped.
#[tokio::test]
async fn standalone_pipelines_have_an_empty_result() {
    let def = pipeline(
        "[{ id: r, type: recall }, { id: k, type: keep }, { id: g, type: generate_records, limit: 2 }]",
        "[{ from: r, to: k }, { from: g, to: k }]",
    );
    let r = go(&def).await.expect("run");
    assert_eq!(r.status, RunStatus::Succeeded);
    assert_eq!((r.steps[0].records_out, r.steps[1].records_in), (0, 2));
}

/// `Ready` checks before anything runs, names what it holds and runs like
/// `run_with`.
#[tokio::test]
async fn ready_checks_then_runs() {
    let ctx = quiet();
    let r = registry();
    let bad = pipeline("[{ id: a, type: generate_records }]", "[]");
    assert!(matches!(
        Ready::new(&r, &bad, &ctx),
        Err(Error::InvalidDefinition(_))
    ));
    let def = with_rows_param("{ type: integer, default: 2 }");
    let ready = Ready::new(&r, &def, &ctx).expect("ready");
    assert_eq!((ready.name(), ready.kind()), ("p", "pipeline"));
    let report = ready
        .run(&r, &ctx, &CancellationToken::new())
        .await
        .expect("run");
    assert_eq!(report.status, RunStatus::Succeeded);
    assert_eq!(report.run_id, ctx.run_id);
    assert_eq!(report.steps[1].records_in, 2);
}
