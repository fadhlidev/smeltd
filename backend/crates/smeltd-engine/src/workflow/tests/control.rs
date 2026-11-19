//! Workflow tests of the control-flow tasks `dummy` and `set_variables`.

use super::*;

/// `dummy` does nothing and hands the previous result on unchanged, so a
/// task after it sees the records of the task before it.
#[tokio::test]
async fn dummy_passes_the_result_on() {
    let def = workflow(
        "[{ id: s, type: start }, { id: e, type: emit, rows: 4 }, { id: d, type: dummy },
          { id: t, type: wait, seconds: 0, for_each_record: true }]",
        "[{ from: s, to: e }, { from: e, to: d }, { from: d, to: t }]",
    );
    let r = go(&def).await;
    assert_eq!(r.status, RunStatus::Succeeded, "{r:?}");
    assert_eq!(steps(&r)[2], ("d", Succeeded, Some(1)));
    assert_eq!(steps(&r)[3], ("t", Succeeded, Some(4)));
    let d = &r.steps[2];
    assert_eq!((d.records_in, d.records_out, d.records_error), (0, 0, 0));
}

/// Values set by a `set_variables` task are read by the pipelines run after
/// it, as `${...}` in their configs; `${...}` in the values themselves are
/// replaced first.
#[tokio::test]
async fn set_variables_task_sets_values_for_later_tasks() {
    let dir = temp_dir("set-task");
    std::fs::write(
        dir.join("use.pipeline.yaml"),
        "apiVersion: smeltd/v1\nkind: Pipeline\nname: use\nnodes:\n  - { id: g, type: generate_records, limit: '${LIMIT}' }\n  - { id: v, type: get_variables, fields: [{ name: t, variable: TAG, type: string }] }\n  - { id: f, type: filter_records, condition: { field: t, op: eq, value: w-x } }\n  - { id: d, type: dummy }\nlinks: [{ from: g, to: v }, { from: v, to: f }, { from: f, to: d, port: \"true\" }]\n",
    )
    .expect("write");
    let def = workflow(
        "[{ id: s, type: start },
          { id: v, type: set_variables, variables: [{ name: LIMIT, value: 3 }, { name: TAG, value: '${run.name}-x' }] },
          { id: p, type: run_pipeline, pipeline: use.pipeline.yaml }]",
        "[{ from: s, to: v }, { from: v, to: p }]",
    );
    let r = go_with(&def, &ctx().with_definition_dir(&dir)).await;
    assert_eq!(r.status, RunStatus::Succeeded, "{r:?}");
    let p = &r.steps[2];
    assert_eq!((p.records_in, p.records_out), (3, 3));
}

/// A later `set_variables` task overrides a given value for the tasks after it.
#[tokio::test]
async fn set_variables_task_overrides_given_values() {
    let dir = temp_dir("set-override");
    std::fs::write(
        dir.join("n.pipeline.yaml"),
        "apiVersion: smeltd/v1\nkind: Pipeline\nname: n\nnodes:\n  - { id: g, type: generate_records, limit: '${N}' }\n  - { id: d, type: dummy }\nlinks: [{ from: g, to: d }]\n",
    )
    .expect("write");
    let def = workflow(
        "[{ id: s, type: start }, { id: a, type: run_pipeline, pipeline: n.pipeline.yaml },
          { id: v, type: set_variables, variables: [{ name: N, value: 5 }] },
          { id: b, type: run_pipeline, pipeline: n.pipeline.yaml }]",
        "[{ from: s, to: a }, { from: a, to: v }, { from: v, to: b }]",
    );
    let ctx = ctx()
        .with_definition_dir(&dir)
        .with_params([("N".to_owned(), serde_json::json!(2))]);
    let r = go_with(&def, &ctx).await;
    assert_eq!(r.status, RunStatus::Succeeded, "{r:?}");
    assert_eq!((r.steps[1].records_in, r.steps[3].records_in), (2, 5));
}
