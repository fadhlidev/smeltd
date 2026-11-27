//! Tests of loading and preparing child definitions.

use serde_json::json;

use super::*;

/// A fresh temp folder for one test.
fn dir(name: &str) -> std::path::PathBuf {
    let d = std::env::temp_dir().join(format!("smeltd-child-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).expect("dir");
    d
}

/// A context reading nothing from the process, rooted at `d`.
fn ctx(d: &Path) -> RunContext {
    RunContext::new()
        .with_process_env(std::iter::empty::<(String, String)>())
        .with_definition_dir(d)
}

/// A pipeline file whose generator limit is the parameter `N`.
const PIPE: &str = "apiVersion: smeltd/v1\nkind: Pipeline\nname: p\nparams: { N: { type: integer, required: true } }\nnodes: [{ id: g, type: generate_records, limit: \"${N}\" }]\nlinks: []\n";

/// A loaded child runs from its own folder and takes params on prepare.
#[test]
fn loads_and_prepares_with_params() {
    let d = dir("ok");
    std::fs::create_dir_all(d.join("sub")).expect("sub");
    std::fs::write(d.join("sub/p.pipeline.yaml"), PIPE).expect("write");
    let reg = Registry::builtin();
    let c = Child::load(&reg, &ctx(&d), "sub/p.pipeline.yaml", Kind::Pipeline, "x").expect("load");
    assert_eq!(c.dir().map(Path::to_path_buf), Some(d.join("sub")));
    let (cx, ready) = c
        .prepare(&reg, BTreeMap::from([("N".to_owned(), json!(3))]))
        .expect("prepare");
    assert_eq!(cx.depth(), 1);
    let Definition::Pipeline(p) = &ready.def else {
        panic!("pipeline")
    };
    assert_eq!(p.nodes[0].config["limit"], json!(3));
    let e = c.prepare(&reg, BTreeMap::new()).expect_err("missing N");
    assert!(
        e.summary
            .starts_with("Pipeline \"sub/p.pipeline.yaml\" can't run: "),
        "{e:?}"
    );
}

/// Missing files, wrong kinds, invalid files, loops and deep nesting fail.
#[test]
fn load_failures() {
    let d = dir("bad");
    std::fs::write(d.join("p.pipeline.yaml"), PIPE).expect("write");
    std::fs::write(
        d.join("bad.pipeline.yaml"),
        "apiVersion: smeltd/v1\nkind: Pipeline\nname: b\nnodes: [{ id: g, type: nope }]\n",
    )
    .expect("write");
    let reg = Registry::builtin();
    let c = ctx(&d);
    let e = Child::load(&reg, &c, "gone.yaml", Kind::Pipeline, "x").expect_err("gone");
    assert!(
        e.summary
            .starts_with("Can't read the pipeline file \"gone.yaml\"")
    );
    let e =
        Child::load(&reg, &c, "p.pipeline.yaml", Kind::Workflow, "run_workflow").expect_err("kind");
    assert_eq!(
        e.summary,
        "\"p.pipeline.yaml\" is a pipeline; run_workflow only runs workflows."
    );
    let e = Child::load(&reg, &c, "bad.pipeline.yaml", Kind::Pipeline, "x").expect_err("bad");
    assert!(
        e.summary
            .starts_with("Pipeline \"bad.pipeline.yaml\" can't run: "),
        "{e:?}"
    );
    let key = d.join("p.pipeline.yaml").canonicalize().expect("canon");
    let looped = c.clone().running_file(key);
    let e = Child::load(&reg, &looped, "p.pipeline.yaml", Kind::Pipeline, "x").expect_err("loop");
    assert!(e.summary.contains("runs itself"));
    let deep = (0..MAX_DEPTH).fold(c, |c, i| c.running_file(format!("/x{i}").into()));
    let e = Child::load(&reg, &deep, "p.pipeline.yaml", Kind::Pipeline, "x").expect_err("deep");
    assert!(e.summary.contains("nested more than 32"), "{e:?}");
}

/// Other errors read as one line; an empty definition error falls back.
#[test]
fn first_problem_of_other_errors() {
    let e = Error::NotImplemented("x");
    assert_eq!(first_problem(&e).0, "not implemented yet: x");
    let empty = Error::InvalidDefinition(smeltd_core::Diagnostics::new());
    assert_eq!(first_problem(&empty).0, empty.to_string());
}
