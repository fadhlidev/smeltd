//! End-to-end runs of built-in nodes through the real executor, for what unit
//! tests of one node can't show: wiring, named inputs and failing a run.

use tokio_util::sync::CancellationToken;

use crate::report::{RunReport, RunStatus, StepStatus};
use crate::{Registry, RunContext};

/// Runs a pipeline with the given `nodes:` and `links:` on the built-in registry.
async fn run(nodes: &str, links: &str) -> RunReport {
    let src =
        format!("apiVersion: smeltd/v1\nkind: Pipeline\nname: p\nnodes: {nodes}\nlinks: {links}\n");
    let registry = Registry::builtin();
    let def = registry.load(&src).expect("valid fixture");
    let ctx = RunContext::new().with_process_env(std::iter::empty::<(String, String)>());
    crate::run_with(&registry, &def, &ctx, &CancellationToken::new())
        .await
        .expect("run")
}

/// `(id, status, in, out)` of every step.
fn counts(r: &RunReport) -> Vec<(&str, StepStatus, u64, u64)> {
    r.steps
        .iter()
        .map(|s| (s.id.as_str(), s.status, s.records_in, s.records_out))
        .collect()
}

/// A grid and a generator meet in `append_streams` (head first) and pass a
/// `dummy` on the way out; every record arrives once.
#[tokio::test]
async fn grid_append_dummy() {
    let r = run(
        "[{ id: grid, type: data_grid, fields: [{ name: x }], rows: [[a], [b]] },
          { id: gen, type: generate_records, limit: 20000, fields: [{ name: x, value: z }] },
          { id: both, type: append_streams },
          { id: pass, type: dummy }]",
        "[{ from: gen, to: both, input: tail }, { from: grid, to: both, input: head },
          { from: both, to: pass }]",
    )
    .await;
    assert_eq!(r.status, RunStatus::Succeeded);
    assert_eq!(
        counts(&r),
        [
            ("grid", StepStatus::Succeeded, 0, 2),
            ("gen", StepStatus::Succeeded, 0, 20000),
            ("both", StepStatus::Succeeded, 20002, 20002),
            ("pass", StepStatus::Succeeded, 20002, 0),
        ]
    );
}

/// `abort_pipeline` past its threshold fails the run with its message.
#[tokio::test]
async fn abort_fails_the_run() {
    let r = run(
        "[{ id: gen, type: generate_records, limit: 10 },
          { id: stop, type: abort_pipeline, threshold: 3, message: Too many. }]",
        "[{ from: gen, to: stop }]",
    )
    .await;
    assert_eq!(r.status, RunStatus::Failed);
    let e = r.first_error().expect("error");
    assert_eq!(e.summary, "Too many.");
    assert_eq!(r.steps[1].status, StepStatus::Failed);
}
