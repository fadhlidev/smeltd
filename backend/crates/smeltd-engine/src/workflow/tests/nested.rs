//! Workflow tests of `run_workflow`: workflows run from a workflow.

use super::*;

/// Writes the workflow file `name` with the given `tasks:` and `edges:`.
fn workflow_file(dir: &std::path::Path, name: &str, tasks: &str, edges: &str) {
    std::fs::write(
        dir.join(name),
        format!("apiVersion: smeltd/v1\nkind: Workflow\nname: c\ntasks: {tasks}\nedges: {edges}\n"),
    )
    .expect("write");
}

/// Writes a pipeline that keeps `n` records for the next task.
fn keeper(dir: &std::path::Path, name: &str, n: u32) {
    std::fs::write(
        dir.join(name),
        format!("apiVersion: smeltd/v1\nkind: Pipeline\nname: k\nnodes: [{{ id: g, type: generate_records, limit: {n} }}, {{ id: k, type: keep }}]\nlinks: [{{ from: g, to: k }}]\n"),
    )
    .expect("write");
}

/// A child workflow runs its pipelines (relative to its own folder); the
/// records its last tasks end with become the task's result, and its
/// counters add up.
#[tokio::test]
async fn runs_a_child_workflow() {
    let dir = temp_dir("nested");
    std::fs::create_dir_all(dir.join("sub")).expect("dir");
    keeper(&dir.join("sub"), "make.pipeline.yaml", 3);
    workflow_file(
        &dir.join("sub"),
        "child.workflow.yaml",
        "[{ id: s, type: start }, { id: p, type: run_pipeline, pipeline: make.pipeline.yaml },
          { id: ok, type: success }]",
        "[{ from: s, to: p }, { from: p, to: ok }]",
    );
    let def = workflow(
        "[{ id: s, type: start }, { id: c, type: run_workflow, workflow: sub/child.workflow.yaml },
          { id: t, type: wait, seconds: 0, for_each_record: true }]",
        "[{ from: s, to: c }, { from: c, to: t }]",
    );
    let r = go_with(&def, &ctx().with_definition_dir(&dir)).await;
    assert_eq!(r.status, RunStatus::Succeeded, "{r:?}");
    assert_eq!(steps(&r)[1], ("c", Succeeded, Some(1)));
    assert_eq!(r.steps[1].records_in, 3);
    assert_eq!(steps(&r)[2], ("t", Succeeded, Some(3)));
    let ids = |s: &[StepReport]| s.iter().map(|c| c.id.clone()).collect::<Vec<_>>();
    let child = r.steps[1].children.as_deref().expect("workflow children");
    assert_eq!(ids(child), ["s", "p", "ok"]);
    let nodes = child[1].children.as_deref().expect("pipeline children");
    assert_eq!(ids(nodes), ["g", "k"]);
    assert_eq!(nodes[0].records_out, 3);
    assert!(r.steps[0].children.is_none());
}

/// The previous result goes into the child's start task, so the child's
/// pipelines can read it.
#[tokio::test]
async fn hands_the_previous_result_in() {
    let dir = temp_dir("nested-in");
    keeper(&dir, "make.pipeline.yaml", 2);
    std::fs::write(
        dir.join("again.pipeline.yaml"),
        "apiVersion: smeltd/v1\nkind: Pipeline\nname: a\nnodes: [{ id: r, type: recall }, { id: k, type: keep }]\nlinks: [{ from: r, to: k }]\n",
    )
    .expect("write");
    workflow_file(
        &dir,
        "child.workflow.yaml",
        "[{ id: s, type: start }, { id: p, type: run_pipeline, pipeline: again.pipeline.yaml }]",
        "[{ from: s, to: p }]",
    );
    let def = workflow(
        "[{ id: s, type: start }, { id: m, type: run_pipeline, pipeline: make.pipeline.yaml },
          { id: c, type: run_workflow, workflow: child.workflow.yaml },
          { id: t, type: wait, seconds: 0, for_each_record: true }]",
        "[{ from: s, to: m }, { from: m, to: c }, { from: c, to: t }]",
    );
    let r = go_with(&def, &ctx().with_definition_dir(&dir)).await;
    assert_eq!(r.status, RunStatus::Succeeded, "{r:?}");
    assert_eq!(steps(&r)[3], ("t", Succeeded, Some(2)));
}

/// A failing child fails the task with the child's first problem; the
/// parent's failure edge handles it.
#[tokio::test]
async fn child_failures_fail_the_task() {
    let dir = temp_dir("nested-fail");
    workflow_file(
        &dir,
        "child.workflow.yaml",
        "[{ id: s, type: start }, { id: x, type: abort, message: stop here }]",
        "[{ from: s, to: x }]",
    );
    let def = workflow(
        "[{ id: s, type: start }, { id: c, type: run_workflow, workflow: child.workflow.yaml },
          { id: h, type: success }]",
        "[{ from: s, to: c }, { from: c, to: h, when: on_failure }]",
    );
    let r = go_with(&def, &ctx().with_definition_dir(&dir)).await;
    assert_eq!(r.status, RunStatus::Succeeded, "{r:?}");
    assert_eq!(steps(&r)[1].1, Failed);
    assert_eq!(steps(&r)[2].1, Succeeded);
    let e = r.steps[1].error.as_ref().expect("error");
    assert_eq!(
        e.summary,
        "Workflow \"child.workflow.yaml\" failed: stop here"
    );
}

/// Missing files, pipelines, broken files and a workflow running itself
/// fail the task with a clear message.
#[tokio::test]
async fn reports_unusable_workflow_files() {
    let dir = temp_dir("nested-bad");
    keeper(&dir, "p.pipeline.yaml", 1);
    std::fs::write(dir.join("bad.workflow.yaml"), "kind: [").expect("write");
    workflow_file(
        &dir,
        "self.workflow.yaml",
        "[{ id: s, type: start }, { id: c, type: run_workflow, workflow: self.workflow.yaml }]",
        "[{ from: s, to: c }]",
    );
    for (file, want) in [
        (
            "gone.workflow.yaml",
            "Can't read the workflow file \"gone.workflow.yaml\"",
        ),
        (
            "p.pipeline.yaml",
            "\"p.pipeline.yaml\" is a pipeline; run_workflow only runs workflows.",
        ),
        (
            "bad.workflow.yaml",
            "Workflow \"bad.workflow.yaml\" can't run: ",
        ),
        (
            "self.workflow.yaml",
            "Workflow \"self.workflow.yaml\" failed: \"self.workflow.yaml\" runs itself",
        ),
    ] {
        let def = workflow(
            &format!(
                "[{{ id: s, type: start }}, {{ id: c, type: run_workflow, workflow: {file} }}]"
            ),
            "[{ from: s, to: c }]",
        );
        let r = go_with(&def, &ctx().with_definition_dir(&dir)).await;
        assert_eq!(r.status, RunStatus::Failed, "{file}");
        let e = r.steps[1].error.as_ref().expect("error");
        assert!(e.summary.starts_with(want), "{file}: {}", e.summary);
    }
}

/// `params:` reaches the child workflow and the pipelines it runs.
#[tokio::test]
async fn params_reach_the_child_workflow() {
    let dir = temp_dir("nested-params");
    std::fs::write(
        dir.join("gen.pipeline.yaml"),
        "apiVersion: smeltd/v1\nkind: Pipeline\nname: g\nnodes: [{ id: g, type: generate_records, limit: '${N}' }, { id: k, type: keep }]\nlinks: [{ from: g, to: k }]\n",
    )
    .expect("write");
    std::fs::write(
        dir.join("child.workflow.yaml"),
        "apiVersion: smeltd/v1\nkind: Workflow\nname: c\nparams: { N: { type: integer, required: true } }\ntasks: [{ id: s, type: start }, { id: p, type: run_pipeline, pipeline: gen.pipeline.yaml }]\nedges: [{ from: s, to: p }]\n",
    )
    .expect("write");
    let def = workflow(
        "[{ id: s, type: start }, { id: c, type: run_workflow, workflow: child.workflow.yaml, params: { N: 5 } },
          { id: m, type: run_workflow, workflow: child.workflow.yaml }]",
        "[{ from: s, to: c }, { from: s, to: m }]",
    );
    let r = go_with(&def, &ctx().with_definition_dir(&dir)).await;
    assert_eq!(steps(&r)[1].1, Succeeded, "{r:?}");
    assert_eq!(r.steps[1].records_in, 5);
    let e = r.steps[2].error.as_ref().expect("missing N");
    assert!(
        e.summary
            .starts_with("Workflow \"child.workflow.yaml\" can't run: "),
        "{e:?}"
    );
}
