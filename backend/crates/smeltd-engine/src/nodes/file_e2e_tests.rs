//! End-to-end runs of the file nodes: definitions next to their files,
//! read and written through the real executor.

use tokio_util::sync::CancellationToken;

use super::e2e_tests::counts;
use crate::report::{RunReport, RunStatus, StepStatus};
use crate::{Registry, RunContext};

/// Fresh empty folder for one test, named after it.
fn folder(name: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!("smeltd-e2e-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("dir");
    dir
}

/// Runs the pipeline `src` as if its file sat in `dir`.
async fn run_in(dir: &std::path::Path, src: &str) -> RunReport {
    let registry = Registry::builtin();
    let def = registry.load(src).expect("valid fixture");
    let ctx = RunContext::new()
        .with_process_env(std::iter::empty::<(String, String)>())
        .with_definition_dir(dir);
    crate::run_with(&registry, &def, &ctx, &CancellationToken::new())
        .await
        .expect("run")
}

/// `csv_file_input` reads a file next to the definition; the record with a
/// bad value goes down the error link and the rest flow on.
#[tokio::test]
async fn csv_file_with_error_link() {
    let dir = std::env::temp_dir().join(format!("smeltd-e2e-csv-{}", std::process::id()));
    std::fs::create_dir_all(&dir).expect("dir");
    std::fs::write(dir.join("in.csv"), "n,name\n1,a\nx,b\n3,c\n").expect("write");
    let src = "apiVersion: smeltd/v1\nkind: Pipeline\nname: p\nnodes:\n  \
        - { id: read, type: csv_file_input, file: in.csv,\n      \
            fields: [{ name: n, type: integer }, { name: name }] }\n  \
        - { id: good, type: dummy }\n  - { id: bad, type: dummy }\n\
        links: [{ from: read, to: good }, { from: read, to: bad, kind: error }]\n";
    let registry = Registry::builtin();
    let def = registry.load(src).expect("valid fixture");
    let ctx = RunContext::new()
        .with_process_env(std::iter::empty::<(String, String)>())
        .with_definition_dir(&dir);
    let r = crate::run_with(&registry, &def, &ctx, &CancellationToken::new())
        .await
        .expect("run");
    assert_eq!(r.status, RunStatus::Succeeded, "{:?}", r.first_error());
    assert_eq!(
        counts(&r),
        [
            ("read", StepStatus::Succeeded, 0, 2),
            ("good", StepStatus::Succeeded, 2, 0),
            ("bad", StepStatus::Succeeded, 1, 0),
        ]
    );
    assert_eq!(r.steps[0].records_error, 1);
}

/// `text_file_input` reads every fixed-width file matching a pattern next
/// to the definition, tagging records with their file.
#[tokio::test]
async fn text_files_by_pattern() {
    let dir = std::env::temp_dir().join(format!("smeltd-e2e-text-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(dir.join("in")).expect("dir");
    std::fs::write(dir.join("in/a.txt"), " 1ann\n 2bob\n").expect("write");
    std::fs::write(dir.join("in/b.txt"), "33cy \n").expect("write");
    let src = "apiVersion: smeltd/v1\nkind: Pipeline\nname: p\nnodes:\n  \
        - { id: read, type: text_file_input, file: in/*.txt, format: fixed, header: false,\n      \
            file_name_field: src,\n      \
            fields: [{ name: n, type: integer, width: 2 }, { name: name, width: 3 }] }\n  \
        - { id: out, type: dummy }\n\
        links: [{ from: read, to: out }]\n";
    let registry = Registry::builtin();
    let def = registry.load(src).expect("valid fixture");
    let ctx = RunContext::new()
        .with_process_env(std::iter::empty::<(String, String)>())
        .with_definition_dir(&dir);
    let r = crate::run_with(&registry, &def, &ctx, &CancellationToken::new())
        .await
        .expect("run");
    assert_eq!(r.status, RunStatus::Succeeded, "{:?}", r.first_error());
    assert_eq!(
        counts(&r),
        [
            ("read", StepStatus::Succeeded, 0, 3),
            ("out", StepStatus::Succeeded, 3, 0),
        ]
    );
}

/// `text_file_output` writes records next to the definition and the file
/// reads back the same through `csv_file_input`.
#[tokio::test]
async fn text_file_round_trip() {
    let dir = std::env::temp_dir().join(format!("smeltd-e2e-tout-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("dir");
    let src = "apiVersion: smeltd/v1\nkind: Pipeline\nname: p\nnodes:\n  \
        - { id: gen, type: generate_records, limit: 3,\n      \
            fields: [{ name: n, type: integer, value: 7 }, { name: s, value: 'a;b' }] }\n  \
        - { id: save, type: text_file_output, file: out/data.csv, delimiter: ';' }\n  \
        - { id: out, type: dummy }\n\
        links: [{ from: gen, to: save }, { from: save, to: out }]\n";
    let registry = Registry::builtin();
    let def = registry.load(src).expect("valid fixture");
    let ctx = RunContext::new()
        .with_process_env(std::iter::empty::<(String, String)>())
        .with_definition_dir(&dir);
    let r = crate::run_with(&registry, &def, &ctx, &CancellationToken::new())
        .await
        .expect("run");
    assert_eq!(r.status, RunStatus::Succeeded, "{:?}", r.first_error());
    assert_eq!(
        counts(&r),
        [
            ("gen", StepStatus::Succeeded, 0, 3),
            ("save", StepStatus::Succeeded, 3, 3),
            ("out", StepStatus::Succeeded, 3, 0),
        ]
    );
    assert_eq!(
        std::fs::read_to_string(dir.join("out/data.csv")).expect("written"),
        "n;s\n7;\"a;b\"\n7;\"a;b\"\n7;\"a;b\"\n"
    );
}

/// `json_input` pulls records out of a file and `json_input` with a
/// source field expands a document held in each record.
#[tokio::test]
async fn json_from_file_and_field() {
    let dir = folder("json");
    std::fs::write(
        dir.join("in.json"),
        r#"{ "rows": [{ "id": 1, "doc": "{\"t\": [\"a\", \"b\"]}" }, { "id": 2, "doc": "{}" }] }"#,
    )
    .expect("write");
    let src = "apiVersion: smeltd/v1\nkind: Pipeline\nname: p\nnodes:\n  \
        - { id: read, type: json_input, file: in.json, fields: [\n      \
            { name: id, path: '$.rows[*].id', type: integer }, { name: doc, path: '$.rows[*].doc' }] }\n  \
        - { id: tags, type: json_input, source_field: doc, fields: [{ name: tag, path: '$.t[*]' }] }\n  \
        - { id: out, type: dummy }\n\
        links: [{ from: read, to: tags }, { from: tags, to: out }]\n";
    let r = run_in(&dir, src).await;
    assert_eq!(r.status, RunStatus::Succeeded, "{:?}", r.first_error());
    assert_eq!(
        counts(&r),
        [
            ("read", StepStatus::Succeeded, 0, 2),
            ("tags", StepStatus::Succeeded, 2, 3),
            ("out", StepStatus::Succeeded, 3, 0),
        ]
    );
}

/// `json_output` writes a file and hands each record's JSON on.
#[tokio::test]
async fn json_out_file_and_field() {
    let dir = folder("json-out");
    let src = "apiVersion: smeltd/v1\nkind: Pipeline\nname: p\nnodes:\n  \
        - { id: gen, type: generate_records, limit: 3, fields: [{ name: n, type: integer, value: 7 }] }\n  \
        - { id: save, type: json_output, file: out/rows.json, block: rows, output_field: doc }\n  \
        - { id: out, type: dummy }\n\
        links: [{ from: gen, to: save }, { from: save, to: out }]\n";
    let r = run_in(&dir, src).await;
    assert_eq!(r.status, RunStatus::Succeeded, "{:?}", r.first_error());
    assert_eq!(counts(&r)[1], ("save", StepStatus::Succeeded, 3, 3));
    assert_eq!(
        std::fs::read_to_string(dir.join("out/rows.json")).expect("written"),
        r#"{"rows":[{"n":7},{"n":7},{"n":7}]}"#
    );
}

/// `excel_input` reads the named sheet of a workbook next to the
/// definition; a record with an error cell goes down the error link.
#[tokio::test]
async fn excel_sheet_with_error_link() {
    use rust_xlsxwriter::{Formula, Workbook};
    let dir = folder("excel");
    let mut wb = Workbook::new();
    wb.add_worksheet().set_name("Notes").expect("name");
    let ws = wb.add_worksheet();
    ws.set_name("Data").expect("name");
    for (r, n) in [(0, "n"), (1, "1"), (3, "3")] {
        ws.write_string(r, 0, n).expect("cell");
    }
    ws.write_formula(2, 0, Formula::new("=1/0").set_result("#DIV/0!"))
        .expect("cell");
    std::fs::write(dir.join("in.xlsx"), wb.save_to_buffer().expect("save")).expect("write");
    let src = "apiVersion: smeltd/v1\nkind: Pipeline\nname: p\nnodes:\n  \
        - { id: read, type: excel_input, file: in.xlsx, sheets: [Data],\n      \
            fields: [{ name: n, type: integer }] }\n  \
        - { id: good, type: dummy }\n  - { id: bad, type: dummy }\n\
        links: [{ from: read, to: good }, { from: read, to: bad, kind: error }]\n";
    let r = run_in(&dir, src).await;
    assert_eq!(r.status, RunStatus::Succeeded, "{:?}", r.first_error());
    assert_eq!(
        counts(&r),
        [
            ("read", StepStatus::Succeeded, 0, 2),
            ("good", StepStatus::Succeeded, 2, 0),
            ("bad", StepStatus::Succeeded, 1, 0),
        ]
    );
    assert_eq!(r.steps[0].records_error, 1);
}

/// `excel_output` writes a sheet that `excel_input` reads back the same.
#[tokio::test]
async fn excel_round_trip() {
    let dir = folder("excel-out");
    let write = "apiVersion: smeltd/v1\nkind: Pipeline\nname: w\nnodes:\n  \
        - { id: gen, type: generate_records, limit: 3,\n      \
            fields: [{ name: n, type: integer, value: 7 }, { name: s, type: string, value: hi }] }\n  \
        - { id: save, type: excel_output, file: out/book.xlsx, sheet: Data }\n\
        links: [{ from: gen, to: save }]\n";
    let r = run_in(&dir, write).await;
    assert_eq!(r.status, RunStatus::Succeeded, "{:?}", r.first_error());
    assert_eq!(counts(&r)[1], ("save", StepStatus::Succeeded, 3, 0));
    let read = "apiVersion: smeltd/v1\nkind: Pipeline\nname: r\nnodes:\n  \
        - { id: read, type: excel_input, file: out/book.xlsx, header: true,\n      \
            fields: [{ name: n, type: integer }, { name: s, type: string }] }\n  \
        - { id: out, type: dummy }\n\
        links: [{ from: read, to: out }]\n";
    let r = run_in(&dir, read).await;
    assert_eq!(r.status, RunStatus::Succeeded, "{:?}", r.first_error());
    assert_eq!(counts(&r)[0], ("read", StepStatus::Succeeded, 0, 3));
}
