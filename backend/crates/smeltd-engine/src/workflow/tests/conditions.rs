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

/// `file_exists` succeeds (adding the file to the result) only when the
/// file is there; relative names are taken from the workflow's folder.
#[tokio::test]
async fn file_exists_checks_one_file() {
    let dir = temp_dir("file-exists");
    std::fs::write(dir.join("in.csv"), "a\n").expect("write");
    let def = |file: &str| {
        workflow(
            &format!("[{{ id: s, type: start }}, {{ id: f, type: file_exists, file: '{file}' }}]"),
            "[{ from: s, to: f }]",
        )
    };
    let ctx = ctx().with_definition_dir(&dir);
    let r = go_with(&def("in.csv"), &ctx).await;
    assert_eq!(r.status, RunStatus::Succeeded, "{r:?}");
    let r = go_with(&def("nope.csv"), &ctx).await;
    assert_eq!(r.status, RunStatus::Failed, "{r:?}");
    let why = &r.steps[1].error.as_ref().expect("problem").summary;
    assert_eq!(why, "Can't find the file \"nope.csv\".");
    let r = go_with(&def("missing-dir/in.csv"), &ctx).await;
    assert_eq!(r.status, RunStatus::Failed, "{r:?}");
}

/// `files_exist` needs every file, and a pattern needs at least one match;
/// the files found are added to the result for the next task.
#[tokio::test]
async fn files_exist_checks_every_file() {
    let dir = temp_dir("files-exist");
    for f in ["a.csv", "b.csv", "c.txt"] {
        std::fs::write(dir.join(f), "x\n").expect("write");
    }
    let def = |files: &str| {
        workflow(
            &format!(
                "[{{ id: s, type: start }}, {{ id: f, type: files_exist, files: {files} }},
                  {{ id: n, type: expect_files, count: 3 }}]"
            ),
            "[{ from: s, to: f }, { from: f, to: n }]",
        )
    };
    let ctx = ctx().with_definition_dir(&dir);
    let r = go_with(&def("['*.csv', c.txt]"), &ctx).await;
    assert_eq!(r.status, RunStatus::Succeeded, "{r:?}");
    let r = go_with(&def("[a.csv, d.csv]"), &ctx).await;
    assert_eq!(r.status, RunStatus::Failed, "{r:?}");
    assert_eq!(steps(&r)[1].1, Failed);
    let why = &r.steps[1].error.as_ref().expect("problem").summary;
    assert_eq!(why, "Can't find the file \"d.csv\".");
    let r = go_with(&def("['*.json']"), &ctx).await;
    assert_eq!(r.status, RunStatus::Failed, "{r:?}");
}

/// `wait_for` waits the given time, then hands the previous result on; a
/// cancelled run stops the wait at once.
#[tokio::test(start_paused = true)]
async fn wait_for_waits() {
    let def = workflow(
        "[{ id: s, type: start }, { id: e, type: emit, rows: 2 }, { id: w, type: wait_for, seconds: 30 },
          { id: t, type: wait, seconds: 0, for_each_record: true }]",
        "[{ from: s, to: e }, { from: e, to: w }, { from: w, to: t }]",
    );
    let started = tokio::time::Instant::now();
    let r = go(&def).await;
    assert_eq!(r.status, RunStatus::Succeeded, "{r:?}");
    assert!(started.elapsed() >= Duration::from_secs(30));
    assert_eq!(steps(&r)[3], ("t", Succeeded, Some(2)));
}
