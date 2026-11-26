//! End-to-end import of the fixture files: snapshot of the YAML and the
//! report, and every converted file passes the engine's full check.

use smeltd_import_pentaho::{Code, FileKind, Import, import_file};

/// Imports the fixture `name`.
fn fixture(name: &str) -> Import {
    let path = format!("{}/tests/fixtures/{name}", env!("CARGO_MANIFEST_DIR"));
    let bytes = std::fs::read(&path).expect("fixture");
    import_file(name, &bytes).expect("import")
}

/// Every output file has no errors under the engine's full check.
fn assert_valid(i: &Import) {
    let reg = smeltd_engine::Registry::builtin();
    for f in &i.files {
        if f.kind == FileKind::Connection {
            let map =
                smeltd_spec::connection::parse_connection_file(&f.content).expect("connection");
            let ds = smeltd_engine::connections::check_written(&map);
            assert!(!ds.has_errors(), "{}:\n{}\n{ds:?}", f.path, f.content);
            continue;
        }
        let (_, ds) = reg.check_source(&f.content);
        assert!(!ds.has_errors(), "{}:\n{}\n{ds:?}", f.path, f.content);
    }
}

/// The simple pipeline converts, validates and matches its snapshots.
#[test]
fn simple_pipeline() {
    let i = fixture("simple.ktr");
    assert_eq!(i.files.len(), 1);
    assert_eq!(i.files[0].path, "simple.pipeline.yaml");
    assert_valid(&i);
    assert_eq!(i.report.count(Code::Placeholder), 1);
    assert_eq!(i.report.count(Code::Skipped), 1);
    assert_eq!(i.report.count(Code::UnresolvedReference), 1);
    insta::assert_snapshot!("simple_pipeline_yaml", i.files[0].content);
    insta::assert_json_snapshot!("simple_pipeline_report", i.report);
}

/// Converted output is already in `smeltd fmt` form.
#[test]
fn output_is_formatted() {
    let i = fixture("simple.ktr");
    let f = &i.files[0].content;
    assert_eq!(&smeltd_spec::fmt::format(f).expect("fmt"), f);
}

/// Filters, switches, appends and aborts get their ports and inputs, and
/// the result passes the engine's port checks.
#[test]
fn routing_pipeline() {
    let i = fixture("routing.ktr");
    assert_valid(&i);
    assert_eq!(i.report.count(Code::Placeholder), 0, "{:?}", i.report);
    insta::assert_snapshot!("routing_pipeline_yaml", i.files[0].content);
}

/// Field shaping and text nodes convert without placeholders and pass the
/// engine's full check.
#[test]
fn fields_pipeline() {
    let i = fixture("fields.ktr");
    assert_valid(&i);
    assert_eq!(i.report.count(Code::Placeholder), 0, "{:?}", i.report);
    insta::assert_snapshot!("fields_pipeline_yaml", i.files[0].content);
    insta::assert_json_snapshot!("fields_pipeline_report", i.report);
}

/// Grids, system facts, variables and results convert without
/// placeholders and pass the engine's full check.
#[test]
fn context_pipeline() {
    let i = fixture("context.ktr");
    assert_valid(&i);
    assert_eq!(i.report.count(Code::Placeholder), 0, "{:?}", i.report);
    insta::assert_snapshot!("context_pipeline_yaml", i.files[0].content);
    insta::assert_json_snapshot!("context_pipeline_report", i.report);
}

/// Calculations and both grouping nodes convert without placeholders and
/// pass the engine's full check.
#[test]
fn compute_pipeline() {
    let i = fixture("compute.ktr");
    assert_valid(&i);
    assert_eq!(i.report.count(Code::Placeholder), 0, "{:?}", i.report);
    insta::assert_snapshot!("compute_pipeline_yaml", i.files[0].content);
    insta::assert_json_snapshot!("compute_pipeline_report", i.report);
}

/// Merge joins and stream lookups take their inputs from the named steps
/// and pass the engine's full check.
#[test]
fn join_pipeline() {
    let i = fixture("join.ktr");
    assert_valid(&i);
    assert_eq!(i.report.count(Code::Placeholder), 0, "{:?}", i.report);
    insta::assert_snapshot!("join_pipeline_yaml", i.files[0].content);
    insta::assert_json_snapshot!("join_pipeline_report", i.report);
}

/// Formulas become SQL expressions that pass the engine's full check.
#[test]
fn formula_pipeline() {
    let i = fixture("formula.ktr");
    assert_valid(&i);
    assert_eq!(i.report.count(Code::Placeholder), 0, "{:?}", i.report);
    insta::assert_snapshot!("formula_pipeline_yaml", i.files[0].content);
    insta::assert_json_snapshot!("formula_pipeline_report", i.report);
}

/// File readers and writers keep their files, layouts and fields.
#[test]
fn files_pipeline() {
    let i = fixture("files.ktr");
    assert_valid(&i);
    assert_eq!(i.report.count(Code::Placeholder), 0, "{:?}", i.report);
    insta::assert_snapshot!("files_pipeline_yaml", i.files[0].content);
    insta::assert_json_snapshot!("files_pipeline_report", i.report);
}

/// Database nodes reference connection files, which come out next to the
/// pipeline with their passwords as secret references.
#[test]
fn database_pipeline() {
    let i = fixture("database.ktr");
    assert_valid(&i);
    assert_eq!(i.report.count(Code::Placeholder), 0, "{:?}", i.report);
    let paths: Vec<&str> = i.files.iter().map(|f| f.path.as_str()).collect();
    assert_eq!(
        paths,
        ["database.pipeline.yaml", "connections/shop_db.yaml"]
    );
    assert_eq!(i.report.count(Code::SecretReference), 1);
    insta::assert_snapshot!("database_pipeline_yaml", i.files[0].content);
    insta::assert_snapshot!("database_connection_yaml", i.files[1].content);
    insta::assert_json_snapshot!("database_pipeline_report", i.report);
}

/// A workflow with every steering, checking and messaging task converts
/// without placeholders, keeps its loop and passes the engine's full check.
#[test]
fn nightly_workflow() {
    let i = fixture("nightly.kjb");
    assert_eq!(i.files[0].path, "nightly.workflow.yaml");
    assert_eq!(i.files[0].kind, FileKind::Workflow);
    assert_eq!(i.files[1].path, "connections/warehouse.yaml");
    assert_valid(&i);
    assert_eq!(i.report.count(Code::Placeholder), 0, "{:?}", i.report);
    assert_eq!(
        &smeltd_spec::fmt::format(&i.files[0].content).expect("fmt"),
        &i.files[0].content
    );
    insta::assert_snapshot!("nightly_workflow_yaml", i.files[0].content);
    insta::assert_json_snapshot!("nightly_workflow_report", i.report);
}
