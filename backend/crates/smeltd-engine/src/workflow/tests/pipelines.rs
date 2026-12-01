//! Workflow tests around `run_pipeline`: pipeline files, failures, and
//! the records, files and variables pipelines hand on.

use super::*;

/// `run_pipeline` runs a pipeline file next to the workflow with the same
/// engine; its counters are the records its sources read and its end nodes
/// received.
#[tokio::test]
async fn runs_pipeline_files() {
    let dir = temp_dir("ok");
    std::fs::write(
        dir.join("p.pipeline.yaml"),
        "apiVersion: smeltd/v1\nkind: Pipeline\nname: p\nnodes:\n  - { id: g, type: generate_records, limit: 7 }\n  - { id: m, type: echo }\n  - { id: l, type: write_to_log }\nlinks: [{ from: g, to: m }, { from: m, to: l }]\n",
    )
    .expect("write");
    let def = workflow(
        "[{ id: s, type: start }, { id: p, type: run_pipeline, pipeline: p.pipeline.yaml }]",
        "[{ from: s, to: p }]",
    );
    let r = go_with(&def, &ctx().with_definition_dir(&dir)).await;
    assert_eq!(r.status, RunStatus::Succeeded, "{r:?}");
    let p = &r.steps[1];
    assert_eq!((p.records_in, p.records_out, p.records_error), (7, 7, 0));
    let abs = dir.join("p.pipeline.yaml");
    let def = workflow(
        &format!(
            "[{{ id: s, type: start }}, {{ id: p, type: run_pipeline, pipeline: '{}' }}]",
            abs.display()
        ),
        "[{ from: s, to: p }]",
    );
    assert_eq!(go(&def).await.status, RunStatus::Succeeded);
}

/// A failing pipeline fails its task only: tasks on other branches go on.
#[tokio::test]
async fn pipeline_failures_stay_in_their_task() {
    let dir = temp_dir("bad");
    std::fs::write(
        dir.join("bad.pipeline.yaml"),
        "apiVersion: smeltd/v1\nkind: Pipeline\nname: bad\nnodes:\n  - { id: g, type: generate_records, limit: 1 }\n  - { id: f, type: fail }\nlinks: [{ from: g, to: f }]\n",
    )
    .expect("write");
    let def = workflow(
        "[{ id: s, type: start }, { id: p, type: run_pipeline, pipeline: bad.pipeline.yaml },
          { id: w, type: wait, seconds: 0.2 }]",
        "[{ from: s, to: p }, { from: s, to: w }]",
    );
    let r = go_with(&def, &ctx().with_definition_dir(&dir)).await;
    assert_eq!(r.status, RunStatus::Failed);
    assert_eq!(r.steps[2].status, Succeeded, "sibling branch not cancelled");
    let e = r.steps[1].error.as_ref().expect("error");
    assert_eq!(
        e.summary,
        "Pipeline \"bad.pipeline.yaml\" failed: This node always fails."
    );
    assert_eq!(e.location.step.as_deref(), Some("p"));
}

/// Pipeline files that can't be found, read or run are task failures with
/// a plain message.
#[tokio::test]
async fn reports_unusable_pipeline_files() {
    let dir = temp_dir("unusable");
    std::fs::write(
        dir.join("w.workflow.yaml"),
        "apiVersion: smeltd/v1\nkind: Workflow\nname: x\ntasks: [{ id: s, type: start }]\n",
    )
    .expect("write");
    std::fs::write(
        dir.join("broken.pipeline.yaml"),
        "apiVersion: smeltd/v1\nkind: Pipeline\nname: b\nnodes: [{ id: g, type: generate_records }]\n",
    )
    .expect("write");
    let problem = |file: &str, ctx: RunContext| {
        let def = workflow(
            &format!(
                "[{{ id: s, type: start }}, {{ id: p, type: run_pipeline, pipeline: {file} }}]"
            ),
            "[{ from: s, to: p }]",
        );
        async move {
            let r = go_with(&def, &ctx).await;
            assert_eq!(r.status, RunStatus::Failed);
            r.steps[1].error.clone().expect("error").summary
        }
    };
    let here = || ctx().with_definition_dir(&dir);
    let s = problem("nope.yaml", here()).await;
    assert!(
        s.starts_with("Can't read the pipeline file \"nope.yaml\""),
        "{s}"
    );
    let s = problem("w.workflow.yaml", here()).await;
    assert_eq!(
        s,
        "\"w.workflow.yaml\" is a workflow; run_pipeline only runs pipelines."
    );
    let s = problem("broken.pipeline.yaml", here()).await;
    assert!(
        s.starts_with("Pipeline \"broken.pipeline.yaml\" can't run: Node \"g\""),
        "{s}"
    );
    let s = problem("p.yaml", ctx()).await;
    assert!(s.contains("absolute path"), "{s}");
    let s = problem("p.yaml", ctx().with_project_dir(&dir)).await;
    assert!(
        s.starts_with("Can't read the pipeline file \"p.yaml\""),
        "{s}"
    );
}

/// Writes `src` as `name` into `dir`.
fn file(dir: &std::path::Path, name: &str, src: &str) {
    std::fs::write(dir.join(name), src).expect("write");
}

/// Pipeline `name` in `dir` with the given nodes and links.
fn pipeline_file(dir: &std::path::Path, name: &str, nodes: &str, links: &str) {
    file(
        dir,
        name,
        &format!(
            "apiVersion: smeltd/v1\nkind: Pipeline\nname: p\nnodes: {nodes}\nlinks: {links}\n"
        ),
    );
}

/// Records a pipeline keeps become its task's result; the next pipeline
/// reads them back, and `for_each_record` runs once per kept record.
#[tokio::test]
async fn pipelines_pass_records_on() {
    let dir = temp_dir("records");
    pipeline_file(
        &dir,
        "make.pipeline.yaml",
        "[{ id: g, type: generate_records, limit: 4 }, { id: k, type: keep }]",
        "[{ from: g, to: k }]",
    );
    pipeline_file(
        &dir,
        "again.pipeline.yaml",
        "[{ id: r, type: recall }, { id: k, type: keep }]",
        "[{ from: r, to: k }]",
    );
    let def = workflow(
        "[{ id: s, type: start }, { id: a, type: run_pipeline, pipeline: make.pipeline.yaml },
          { id: b, type: run_pipeline, pipeline: again.pipeline.yaml },
          { id: t, type: wait, seconds: 0, for_each_record: true }]",
        "[{ from: s, to: a }, { from: a, to: b }, { from: b, to: t }]",
    );
    let r = go_with(&def, &ctx().with_definition_dir(&dir)).await;
    assert_eq!(r.status, RunStatus::Succeeded, "{r:?}");
    assert_eq!(r.steps[2].records_in, 4, "recall read the 4 kept records");
    assert_eq!(steps(&r)[3], ("t", Succeeded, Some(4)));
}

/// The built-in result nodes: `to_result` keeps records for the next task,
/// whose `from_result` reads them back with the fields it asks for.
#[tokio::test]
async fn result_nodes_pass_records_between_pipelines() {
    let dir = temp_dir("result-nodes");
    pipeline_file(
        &dir,
        "make.pipeline.yaml",
        "[{ id: g, type: generate_records, limit: 5,
            fields: [{ name: id, type: integer, value: 1 }, { name: s, value: x }] },
          { id: k, type: to_result }]",
        "[{ from: g, to: k }]",
    );
    pipeline_file(
        &dir,
        "read.pipeline.yaml",
        "[{ id: r, type: from_result, fields: [{ name: s, type: string }] },
          { id: l, type: write_to_log }]",
        "[{ from: r, to: l }]",
    );
    let def = workflow(
        "[{ id: s, type: start }, { id: a, type: run_pipeline, pipeline: make.pipeline.yaml },
          { id: b, type: run_pipeline, pipeline: read.pipeline.yaml }]",
        "[{ from: s, to: a }, { from: a, to: b }]",
    );
    let r = go_with(&def, &ctx().with_definition_dir(&dir)).await;
    assert_eq!(r.status, RunStatus::Succeeded, "{r:?}");
    assert_eq!(r.steps[1].records_out, 5, "kept by to_result");
    assert_eq!(r.steps[2].records_in, 5, "read back by from_result");
    assert_eq!(r.steps[2].records_out, 5);
}

/// With `for_each_record`, each pipeline run sees only its record, and the
/// results of every run are combined for the next task.
#[tokio::test]
async fn per_record_pipeline_runs_combine_results() {
    let dir = temp_dir("each");
    pipeline_file(
        &dir,
        "one.pipeline.yaml",
        "[{ id: r, type: recall }, { id: k, type: keep }, { id: f, type: note_file, path: out.csv }]",
        "[{ from: r, to: k }]",
    );
    let def = workflow(
        "[{ id: s, type: start }, { id: e, type: emit, rows: 3 },
          { id: p, type: run_pipeline, pipeline: one.pipeline.yaml, for_each_record: true },
          { id: t, type: wait, seconds: 0, for_each_record: true },
          { id: c, type: expect_files, count: 3 }]",
        "[{ from: s, to: e }, { from: e, to: p }, { from: p, to: t }, { from: p, to: c }]",
    );
    let r = go_with(&def, &ctx().with_definition_dir(&dir)).await;
    assert_eq!(r.status, RunStatus::Succeeded, "{r:?}");
    assert_eq!(steps(&r)[2], ("p", Succeeded, Some(3)));
    assert_eq!(r.steps[2].records_in, 3, "one record per run");
    assert_eq!(steps(&r)[3], ("t", Succeeded, Some(3)));
    assert_eq!(r.steps[4].status, Succeeded, "files of all 3 runs combined");
}

/// Files a pipeline notes are handed on as written; the file list of the previous task reaches the pipeline too.
#[tokio::test]
async fn pipelines_pass_files_on() {
    let dir = temp_dir("files");
    pipeline_file(
        &dir,
        "note.pipeline.yaml",
        "[{ id: a, type: note_file, path: a.csv }, { id: b, type: note_file, path: b.csv }]",
        "[]",
    );
    pipeline_file(
        &dir,
        "pass.pipeline.yaml",
        "[{ id: f, type: pass_files }]",
        "[]",
    );
    let def = workflow(
        "[{ id: s, type: start }, { id: n, type: run_pipeline, pipeline: note.pipeline.yaml },
          { id: c, type: expect_files, count: 2 },
          { id: p, type: run_pipeline, pipeline: pass.pipeline.yaml },
          { id: d, type: expect_files, count: 2 }, { id: z, type: expect_files, count: 1 }]",
        "[{ from: s, to: n }, { from: n, to: c, when: on_success }, { from: n, to: p },
          { from: p, to: d, when: on_success }, { from: p, to: z, when: on_success }]",
    );
    let r = go_with(&def, &ctx().with_definition_dir(&dir)).await;
    assert_eq!(steps(&r)[2].1, Succeeded);
    assert_eq!(steps(&r)[4].1, Succeeded);
    let e = r.steps[5].error.as_ref().expect("wrong count fails");
    assert_eq!(e.summary, "Expected 1 files, got 2.");
}

/// The built-in file nodes: `set_files_in_result` hands on the files named
/// in records, the next task's `get_files_from_result` lists them back.
#[tokio::test]
async fn file_nodes_pass_files_between_pipelines() {
    let dir = temp_dir("file-nodes");
    pipeline_file(
        &dir,
        "set.pipeline.yaml",
        "[{ id: g, type: generate_records, limit: 3, fields: [{ name: f, value: in/a.csv }] },
          { id: k, type: set_files_in_result, field: f }]",
        "[{ from: g, to: k }]",
    );
    pipeline_file(
        &dir,
        "get.pipeline.yaml",
        "[{ id: r, type: get_files_from_result }, { id: l, type: write_to_log }]",
        "[{ from: r, to: l }]",
    );
    let def = workflow(
        "[{ id: s, type: start }, { id: a, type: run_pipeline, pipeline: set.pipeline.yaml },
          { id: c, type: expect_files, count: 3 },
          { id: b, type: run_pipeline, pipeline: get.pipeline.yaml }]",
        "[{ from: s, to: a }, { from: a, to: c, when: on_success }, { from: a, to: b }]",
    );
    let r = go_with(&def, &ctx().with_definition_dir(&dir)).await;
    assert_eq!(r.status, RunStatus::Succeeded, "{r:?}");
    assert_eq!(steps(&r)[2].1, Succeeded, "3 files handed on");
    assert_eq!(r.steps[3].records_in, 3, "listed by get_files_from_result");
}

/// A value set by one pipeline is read by the pipelines run after it, both
/// as `${...}` in a config and through `get_variables`.
#[tokio::test]
async fn set_variables_reach_later_tasks() {
    let dir = temp_dir("vars");
    std::fs::write(
        dir.join("set.pipeline.yaml"),
        "apiVersion: smeltd/v1\nkind: Pipeline\nname: set\nnodes:\n  - { id: g, type: data_grid, fields: [{ name: n, type: integer }], rows: [[3]] }\n  - { id: s, type: set_variables, variables: [{ field: n, variable: LIMIT }] }\nlinks: [{ from: g, to: s }]\n",
    )
    .expect("write");
    std::fs::write(
        dir.join("use.pipeline.yaml"),
        "apiVersion: smeltd/v1\nkind: Pipeline\nname: use\nnodes:\n  - { id: g, type: generate_records, limit: '${LIMIT}' }\n  - { id: v, type: get_variables, fields: [{ name: l, variable: LIMIT, type: integer }] }\n  - { id: f, type: filter_records, condition: { field: l, op: eq, value: 3 } }\n  - { id: d, type: dummy }\nlinks: [{ from: g, to: v }, { from: v, to: f }, { from: f, to: d, port: \"true\" }]\n",
    )
    .expect("write");
    let def = workflow(
        "[{ id: s, type: start }, { id: a, type: run_pipeline, pipeline: set.pipeline.yaml },
          { id: b, type: run_pipeline, pipeline: use.pipeline.yaml }]",
        "[{ from: s, to: a }, { from: a, to: b }]",
    );
    let r = go_with(&def, &ctx().with_definition_dir(&dir)).await;
    assert_eq!(r.status, RunStatus::Succeeded, "{r:?}");
    let b = &r.steps[2];
    assert_eq!((b.records_in, b.records_out), (3, 3));
}

/// `params:` hands fixed values and, per record, field values to the
/// pipeline's parameters; a field value without a record fails the task.
#[tokio::test]
async fn params_reach_the_pipeline() {
    let dir = temp_dir("params");
    std::fs::write(
        dir.join("gen.pipeline.yaml"),
        "apiVersion: smeltd/v1\nkind: Pipeline\nname: g\nparams: { N: { type: integer, required: true } }\nnodes: [{ id: g, type: generate_records, limit: '${N}' }, { id: k, type: keep }]\nlinks: [{ from: g, to: k }]\n",
    )
    .expect("write");
    let def = workflow(
        "[{ id: s, type: start }, { id: e, type: emit, rows: 3 },
          { id: p, type: run_pipeline, pipeline: gen.pipeline.yaml, for_each_record: true,
            params: { N: { field: n } } },
          { id: f, type: run_pipeline, pipeline: gen.pipeline.yaml, params: { N: 4 } },
          { id: x, type: run_pipeline, pipeline: gen.pipeline.yaml, params: { N: { field: n } } }]",
        "[{ from: s, to: e }, { from: e, to: p }, { from: s, to: f }, { from: s, to: x }]",
    );
    let r = go_with(&def, &ctx().with_definition_dir(&dir)).await;
    assert_eq!(steps(&r)[2], ("p", Succeeded, Some(3)));
    // N = 0, 1, 2; a per-record run counts at least the record it was given.
    assert_eq!(r.steps[2].records_in, 1 + 1 + 2);
    assert_eq!(r.steps[3].records_in, 4);
    let e = r.steps[4].error.as_ref().expect("no record");
    assert!(e.summary.contains("Run the step per record"), "{e:?}");
}

/// Reserved parameter names are refused when the workflow is checked.
#[tokio::test]
async fn params_names_are_checked() {
    let def = workflow(
        "[{ id: s, type: start }, { id: p, type: run_pipeline, pipeline: x.pipeline.yaml, params: { run.id: 1 } }]",
        "[{ from: s, to: p }]",
    );
    let e = run_with(&registry(), &def, &ctx(), &CancellationToken::new())
        .await
        .expect_err("invalid");
    assert!(e.to_string().contains("set by smeltd itself"), "{e}");
}
