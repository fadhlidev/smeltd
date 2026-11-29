//! Tests for [`super::format`]: canonical key order, comments kept with their
//! key, layout normalised, meaning never changed.

use super::format;

/// Formats `src`, panicking with the problem if it fails.
fn ok(src: &str) -> String {
    format(src).unwrap_or_else(|d| panic!("{d:?}"))
}

/// Top-level keys move into canonical order; unknown keys keep their
/// relative order after the known ones.
#[test]
fn orders_top_level_keys() {
    let src = "nodes: []\nzeta: 1\nname: p\nkind: Pipeline\nalpha: 2\napiVersion: smeltd/v1\n";
    assert_eq!(
        ok(src),
        "apiVersion: smeltd/v1\nkind: Pipeline\nname: p\nnodes: []\nzeta: 1\nalpha: 2\n"
    );
}

/// The full canonical order of a pipeline.
#[test]
fn orders_every_pipeline_key() {
    let src = "layout: {}\nlinks: []\nnodes: []\nparams: {}\ntags: []\ndescription: d\nname: p\nkind: Pipeline\napiVersion: smeltd/v1\n";
    assert_eq!(
        ok(src),
        "apiVersion: smeltd/v1\nkind: Pipeline\nname: p\ndescription: d\ntags: []\nparams: {}\nnodes: []\nlinks: []\nlayout: {}\n"
    );
}

/// Workflows order tasks before edges.
#[test]
fn orders_workflow_keys() {
    let src = "edges: [{ to: b, when: on_success, from: a }]\ntasks: [{ type: start, id: a }]\nkind: Workflow\n";
    assert_eq!(
        ok(src),
        "kind: Workflow\ntasks: [{ id: a, type: start }]\nedges: [{ from: a, to: b, when: on_success }]\n"
    );
}

/// Steps put `id` and `type` and the engine keys first; their own config
/// keys stay in the order the author wrote them.
#[test]
fn orders_step_keys() {
    let src = "\
nodes:
  - limit: 3
    movement: distribute
    type: generate_records
    fields: []
    copies: 2
    id: gen
";
    assert_eq!(
        ok(src),
        "\
nodes:
  - id: gen
    type: generate_records
    copies: 2
    movement: distribute
    limit: 3
    fields: []
"
    );
    let tasks = "tasks:\n  - { for_each_record: true, type: t, id: a }\n";
    assert_eq!(
        ok(tasks),
        "tasks:\n  - { id: a, type: t, for_each_record: true }\n"
    );
}

/// Keys nested inside a step's config are left alone.
#[test]
fn keeps_config_values_untouched() {
    let src = "nodes:\n  - id: g\n    fields:\n      - { value: x, type: string, name: m }\n";
    assert_eq!(ok(src), src);
}

/// Links and parameter declarations get their canonical order too.
#[test]
fn orders_links_and_params() {
    let src = "\
params:
  day:
    description: d
    required: true
    type: date
  short: 5
links:
  - kind: error
    port: \"true\"
    to: b
    from: a
";
    assert_eq!(
        ok(src),
        "\
params:
  day:
    type: date
    required: true
    description: d
  short: 5
links:
  - from: a
    to: b
    port: \"true\"
    kind: error
"
    );
}

/// A comment above a key, or at the end of its line, moves with the key.
#[test]
fn comments_move_with_their_key() {
    let src = "\
# about this file
nodes: [] # the steps
# who we are
name: p
kind: Pipeline
";
    assert_eq!(
        ok(src),
        "\
# about this file
kind: Pipeline
# who we are
name: p
nodes: [] # the steps
"
    );
}

/// Comments after the last key of a mapping stay at its end.
#[test]
fn keeps_trailing_comments() {
    let src = "name: p\nkind: Pipeline\n# the end\n";
    assert_eq!(ok(src), "kind: Pipeline\nname: p\n# the end\n");
}

/// Blank lines between keys survive; layout and quoting are normalised.
#[test]
fn normalises_layout() {
    let src = "kind:   Pipeline\n\n\nname: 'p'\nnodes:\n    -   id: a\n        type: t\n";
    assert_eq!(
        ok(src),
        "kind: Pipeline\n\nname: \"p\"\nnodes:\n  - id: a\n    type: t\n"
    );
}

/// Formatting an already formatted file changes nothing.
#[test]
fn is_idempotent() {
    for src in [
        include_str!("../../../../examples/hello.pipeline.yaml"),
        include_str!("../../../../examples/hello.workflow.yaml"),
        include_str!("../../../../examples/parallel.pipeline.yaml"),
    ] {
        let once = ok(src);
        assert_eq!(ok(&once), once);
    }
}

/// The bundled examples are already in canonical form.
#[test]
fn examples_are_formatted() {
    for src in [
        include_str!("../../../../examples/hello.pipeline.yaml"),
        include_str!("../../../../examples/hello.workflow.yaml"),
        include_str!("../../../../examples/parallel.pipeline.yaml"),
        include_str!("../../../../examples/shop/csv_to_pg.pipeline.yaml"),
        include_str!("../../../../examples/shop/pg_to_excel.pipeline.yaml"),
        include_str!("../../../../examples/shop/nightly.workflow.yaml"),
        include_str!("../../../../examples/shop/orders_to_lake.pipeline.yaml"),
    ] {
        assert_eq!(ok(src), src);
    }
}

/// Invalid YAML is reported with its position and nothing is produced.
#[test]
fn rejects_bad_yaml() {
    let d = format("kind: [Pipeline\n").expect_err("bad yaml");
    assert!(d.is_error());
    assert!(
        d.summary.starts_with("The file is not valid YAML"),
        "{}",
        d.summary
    );
    assert!(d.location.line.is_some());
}

/// Moving a key above the anchor it refers to would break the file, so the
/// file is refused instead of rewritten.
#[test]
fn refuses_to_change_meaning() {
    let src = "nodes: &n []\nkind: Pipeline\nname: *n\n";
    let d = format(src).expect_err("alias before anchor");
    assert_eq!(
        d.summary,
        "Can't format this file without changing what it means. It was left as it is."
    );
    assert!(d.detail.is_some());
}

/// Empty input stays empty; a lone comment is kept.
#[test]
fn handles_empty_files() {
    assert_eq!(ok(""), "");
    assert_eq!(ok("# nothing yet\n"), "# nothing yet\n");
}

/// Kept trailing blank lines (`|+`) would be trimmed by the printer, which
/// changes the value: the file is refused instead.
#[test]
fn refuses_to_trim_kept_blank_lines() {
    let d = format("a: |+\n  x\n\n").expect_err("keep chomping");
    assert!(
        d.summary.contains("without changing what it means"),
        "{}",
        d.summary
    );
}

/// A layout the syntax tree refuses is reported at its line and column,
/// with the parser's message.
#[test]
fn unreadable_points_at_the_problem() {
    let src = "a: b\nc: [d\n";
    let e = yaml_parser::parse(src).expect_err("unclosed flow sequence");
    let d = super::unreadable(&e, src);
    assert!(d.summary.contains("can't be formatted"), "{}", d.summary);
    assert_eq!(d.detail.as_deref(), Some(e.message()));
    assert!(d.location.line.is_some_and(|l| l >= 2), "{:?}", d.location);
    assert!(d.location.column.is_some());
}
