//! Workflow tests of the condition tasks.

use serde_json::json;

use super::*;

/// `simple_evaluation` reads variables when it runs (so a value set earlier
/// in the run counts) and picks the `on_success` or `on_failure` edge.
#[tokio::test]
async fn simple_evaluation_picks_the_edge() {
    let def = workflow(
        "[{ id: s, type: start },
          { id: v, type: set_variables, variables: [{ name: N, value: 7 }] },
          { id: e, type: simple_evaluation, variables: [{ name: n, variable: N, type: integer }],
            condition: { field: n, op: gt, value: 5 } },
          { id: yes, type: dummy }, { id: no, type: dummy }]",
        "[{ from: s, to: v }, { from: v, to: e },
          { from: e, to: yes, when: on_success }, { from: e, to: no, when: on_failure }]",
    );
    let r = go(&def).await;
    assert_eq!(r.status, RunStatus::Succeeded, "{r:?}");
    assert_eq!(
        steps(&r)[3..],
        [("yes", Succeeded, Some(1)), ("no", Skipped, Some(0))]
    );

    let def = workflow(
        "[{ id: s, type: start },
          { id: e, type: simple_evaluation, variables: [{ name: n, variable: N, type: integer }],
            condition: { field: n, op: gt, value: 5 } },
          { id: yes, type: dummy }, { id: no, type: dummy }]",
        "[{ from: s, to: e }, { from: e, to: yes, when: on_success }, { from: e, to: no, when: on_failure }]",
    );
    let r = go_with(&def, &ctx().with_params([("N".into(), json!(2))])).await;
    assert_eq!(r.status, RunStatus::Succeeded, "{r:?}");
    assert_eq!(steps(&r)[1], ("e", Failed, Some(1)));
    let why = r.steps[1].error.as_ref().map(|d| d.summary.as_str());
    assert_eq!(why, Some("The condition is not met."));
    assert_eq!(
        steps(&r)[2..],
        [("yes", Skipped, Some(0)), ("no", Succeeded, Some(1))]
    );
}

/// Without an edge for failure, a condition that doesn't hold (or is null
/// because the variable is unset) fails the workflow; a condition on a
/// missing field is reported under `condition`.
#[tokio::test]
async fn simple_evaluation_failures() {
    let one = |cond: &str| {
        workflow(
            &format!(
                "[{{ id: s, type: start }}, {{ id: e, type: simple_evaluation,
                  variables: [{{ name: n, variable: N, type: integer }}], condition: {cond} }}]"
            ),
            "[{ from: s, to: e }]",
        )
    };
    let r = go(&one("{ field: n, op: eq, value: 1 }")).await;
    assert_eq!(r.status, RunStatus::Failed, "{r:?}");
    let r = go_with(
        &one("{ field: x, op: eq, value: 1 }"),
        &ctx().with_params([("N".into(), json!(1))]),
    )
    .await;
    assert_eq!(r.status, RunStatus::Failed, "{r:?}");
    let d = r.steps[1].error.clone().expect("problem");
    assert!(d.summary.contains('x'), "{d:?}");
    assert_eq!(
        d.location.path.map(|p| p.to_string()).as_deref(),
        Some("condition.field")
    );
    let r = go_with(
        &one("{ field: n, op: eq, value: 1 }"),
        &ctx().with_params([("N".into(), json!("one"))]),
    )
    .await;
    assert_eq!(r.status, RunStatus::Failed, "{r:?}");
}

/// Per record, the condition sees the record's fields next to the variables,
/// and the task hands the record on when it holds.
#[tokio::test]
async fn simple_evaluation_per_record() {
    let def = workflow(
        "[{ id: s, type: start }, { id: e, type: emit, rows: 4 },
          { id: c, type: simple_evaluation, for_each_record: true,
            variables: [{ name: lim, variable: LIM, type: integer }],
            condition: { field: n, op: lt, other: lim } }]",
        "[{ from: s, to: e }, { from: e, to: c }]",
    );
    let r = go_with(&def, &ctx().with_params([("LIM".into(), json!(10))])).await;
    assert_eq!(r.status, RunStatus::Succeeded, "{r:?}");
    assert_eq!(steps(&r)[2], ("c", Succeeded, Some(4)));
    let r = go_with(&def, &ctx().with_params([("LIM".into(), json!(2))])).await;
    assert_eq!(r.status, RunStatus::Failed, "{r:?}");
}
