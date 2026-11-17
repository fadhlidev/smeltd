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

/// `filter_records` splits a grid by its condition; every record lands on
/// exactly one port.
#[tokio::test]
async fn filter_splits_records() {
    let r = run(
        "[{ id: grid, type: data_grid, fields: [{ name: age, type: integer }],
            rows: [[\"17\"], [\"30\"], [null], [\"18\"]] },
          { id: adults, type: filter_records,
            condition: { field: age, op: ge, value: 18 } },
          { id: yes, type: dummy }, { id: no, type: dummy }]",
        "[{ from: grid, to: adults }, { from: adults, port: \"true\", to: yes },
          { from: adults, port: \"false\", to: no }]",
    )
    .await;
    assert_eq!(r.status, RunStatus::Succeeded, "{:?}", r.first_error());
    let c = counts(&r);
    assert_eq!(c[1], ("adults", StepStatus::Succeeded, 4, 4));
    assert_eq!(c[2], ("yes", StepStatus::Succeeded, 2, 0));
    assert_eq!(c[3], ("no", StepStatus::Succeeded, 2, 0));
}

/// `switch` sends each record to its case's port, the rest to `default`;
/// an unlinked case port drops its records.
#[tokio::test]
async fn switch_routes_records() {
    let r = run(
        "[{ id: gen, type: generate_records, limit: 3000, fields: [{ name: c, value: ID }] },
          { id: grid, type: data_grid, fields: [{ name: c }], rows: [[NL], [US], [null]] },
          { id: both, type: append_streams },
          { id: sw, type: switch, field: c, cases: [
              { port: asia, values: [ID, SG] }, { port: eu, values: [NL] }] },
          { id: asia, type: dummy }, { id: other, type: dummy }]",
        "[{ from: gen, to: both, input: head }, { from: grid, to: both, input: tail },
          { from: both, to: sw }, { from: sw, port: asia, to: asia },
          { from: sw, port: default, to: other }]",
    )
    .await;
    assert_eq!(r.status, RunStatus::Succeeded, "{:?}", r.first_error());
    let c = counts(&r);
    assert_eq!(c[3], ("sw", StepStatus::Succeeded, 3003, 3002));
    assert_eq!(c[4], ("asia", StepStatus::Succeeded, 3000, 0));
    assert_eq!(c[5], ("other", StepStatus::Succeeded, 2, 0));
}

/// Validation knows the ports: `switch` lists its case ports and `default`,
/// and a bad condition is reported before anything runs.
#[test]
fn validation_checks_ports_and_conditions() {
    let load = |nodes: &str, links: &str| {
        let src = format!(
            "apiVersion: smeltd/v1\nkind: Pipeline\nname: p\nnodes: {nodes}\nlinks: {links}\n"
        );
        Registry::builtin()
            .load(&src)
            .err()
            .map(|e| e.to_string())
            .unwrap_or_default()
    };
    let bad_port = load(
        "[{ id: g, type: generate_records, limit: 1 },
          { id: sw, type: switch, field: c, cases: [{ port: a, values: [x] }] },
          { id: d, type: dummy }]",
        "[{ from: g, to: sw }, { from: sw, port: b, to: d }]",
    );
    assert!(bad_port.contains("\"b\""), "{bad_port}");
    assert!(bad_port.contains("default"), "{bad_port}");
    let bad_regex = load(
        "[{ id: g, type: generate_records, limit: 1 },
          { id: f, type: filter_records, condition: { field: x, op: matches, value: \"(\" } }]",
        "[{ from: g, to: f }]",
    );
    assert!(
        bad_regex.contains("not a valid regular expression"),
        "{bad_regex}"
    );
}

/// `select_values` retypes a field; the bad record goes down the error link
/// and the rest goes on renamed.
#[tokio::test]
async fn select_values_retypes_and_rejects() {
    let r = run(
        "[{ id: grid, type: data_grid, fields: [{ name: a }, { name: b }],
            rows: [[\"1\", x], [\"oops\", y], [\"3\", z]] },
          { id: tidy, type: select_values,
            fields: [{ name: a, rename: n, type: integer }] },
          { id: ok, type: dummy }, { id: bad, type: dummy }]",
        "[{ from: grid, to: tidy }, { from: tidy, to: ok },
          { from: tidy, to: bad, kind: error }]",
    )
    .await;
    assert_eq!(r.status, RunStatus::Succeeded, "{:?}", r.first_error());
    let c = counts(&r);
    assert_eq!(c[1], ("tidy", StepStatus::Succeeded, 3, 2));
    assert_eq!(c[2], ("ok", StepStatus::Succeeded, 2, 0));
    assert_eq!(c[3], ("bad", StepStatus::Succeeded, 1, 0));
}

/// `add_constants` appends a typed field that downstream nodes can use.
#[tokio::test]
async fn add_constants_feeds_downstream() {
    let r = run(
        "[{ id: gen, type: generate_records, limit: 5, fields: [{ name: a, value: x }] },
          { id: tag, type: add_constants, fields: [{ name: k, type: integer, value: 3 }] },
          { id: big, type: filter_records, condition: { field: k, op: ge, value: 3 } },
          { id: ok, type: dummy }]",
        "[{ from: gen, to: tag }, { from: tag, to: big }, { from: big, to: ok, port: \"true\" }]",
    )
    .await;
    assert_eq!(r.status, RunStatus::Succeeded, "{:?}", r.first_error());
    assert_eq!(counts(&r)[3], ("ok", StepStatus::Succeeded, 5, 0));
}

/// `add_sequence` numbers records across batches and refuses copies.
#[tokio::test]
async fn add_sequence_numbers_records() {
    let r = run(
        "[{ id: gen, type: generate_records, limit: 10000 },
          { id: seq, type: add_sequence, field: n, start: 0 },
          { id: last, type: filter_records, condition: { field: n, op: eq, value: 9999 } },
          { id: ok, type: dummy }]",
        "[{ from: gen, to: seq }, { from: seq, to: last }, { from: last, to: ok, port: \"true\" }]",
    )
    .await;
    assert_eq!(r.status, RunStatus::Succeeded, "{:?}", r.first_error());
    assert_eq!(counts(&r)[3], ("ok", StepStatus::Succeeded, 1, 0));
}

/// `calculator` computes from fields, and records dividing by 0 take the
/// error link.
#[tokio::test]
async fn calculator_computes_and_rejects() {
    let r = run(
        "[{ id: grid, type: data_grid, fields: [{ name: p, type: integer }, { name: q, type: integer }],
            rows: [[6, 2], [1, 0], [9, 3]] },
          { id: calc, type: calculator, fields: [
              { name: r, op: div, a: p, b: q },
              { name: big, op: mul, a: r, value: 10 }] },
          { id: high, type: filter_records, condition: { field: big, op: ge, value: 30 } },
          { id: ok, type: dummy }, { id: bad, type: dummy }]",
        "[{ from: grid, to: calc }, { from: calc, to: high },
          { from: calc, to: bad, kind: error },
          { from: high, to: ok, port: \"true\" }]",
    )
    .await;
    assert_eq!(r.status, RunStatus::Succeeded, "{:?}", r.first_error());
    let c = counts(&r);
    assert_eq!(c[1], ("calc", StepStatus::Succeeded, 3, 2));
    assert_eq!(c[3], ("ok", StepStatus::Succeeded, 2, 0));
    assert_eq!(c[4], ("bad", StepStatus::Succeeded, 1, 0));
}

/// `formula` computes SQL expressions; results not fitting `type` take the error link.
#[tokio::test]
async fn formula_computes_and_rejects() {
    let r = run(
        "[{ id: grid, type: data_grid, fields: [{ name: Code, type: string }, { name: n, type: integer }],
            rows: [[a1, 2], [b, 5], [c3, 7]] },
          { id: f, type: formula, fields: [
              { name: num, expression: \"substr(Code, 2)\", type: integer },
              { name: score, expression: \"num * n\" }] },
          { id: high, type: filter_records, condition: { field: score, op: ge, value: 10 } },
          { id: ok, type: dummy }, { id: bad, type: dummy }]",
        "[{ from: grid, to: f }, { from: f, to: high },
          { from: f, to: bad, kind: error },
          { from: high, to: ok, port: \"true\" }]",
    )
    .await;
    assert_eq!(r.status, RunStatus::Succeeded, "{:?}", r.first_error());
    let c = counts(&r);
    assert_eq!(c[1], ("f", StepStatus::Succeeded, 3, 2));
    assert_eq!(c[3], ("ok", StepStatus::Succeeded, 1, 0));
    assert_eq!(c[4], ("bad", StepStatus::Succeeded, 1, 0));
}

/// `string_operations` cleans text before a filter compares it.
#[tokio::test]
async fn string_operations_cleans_text() {
    let r = run(
        "[{ id: grid, type: data_grid, fields: [{ name: c, type: string }],
            rows: [[\"  ab \"], [AB], [x]] },
          { id: tidy, type: string_operations, fields: [{ field: c, trim: both, case: upper }] },
          { id: same, type: filter_records, condition: { field: c, op: eq, value: AB } },
          { id: ok, type: dummy }]",
        "[{ from: grid, to: tidy }, { from: tidy, to: same },
          { from: same, to: ok, port: \"true\" }]",
    )
    .await;
    assert_eq!(r.status, RunStatus::Succeeded, "{:?}", r.first_error());
    let c = counts(&r);
    assert_eq!(c[1], ("tidy", StepStatus::Succeeded, 3, 3));
    assert_eq!(c[3], ("ok", StepStatus::Succeeded, 2, 0));
}

/// `replace_in_string` rewrites text before a filter compares it.
#[tokio::test]
async fn replace_in_string_rewrites_text() {
    let r = run(
        "[{ id: grid, type: data_grid, fields: [{ name: c, type: string }],
            rows: [[jkt], [JKT], [jktx]] },
          { id: fix, type: replace_in_string,
            fields: [{ field: c, rules: [{ search: jkt, with: Jakarta, whole_word: true, ignore_case: true }] }] },
          { id: same, type: filter_records, condition: { field: c, op: eq, value: Jakarta } },
          { id: ok, type: dummy }]",
        "[{ from: grid, to: fix }, { from: fix, to: same },
          { from: same, to: ok, port: \"true\" }]",
    )
    .await;
    assert_eq!(r.status, RunStatus::Succeeded, "{:?}", r.first_error());
    let c = counts(&r);
    assert_eq!(c[1], ("fix", StepStatus::Succeeded, 3, 3));
    assert_eq!(c[3], ("ok", StepStatus::Succeeded, 2, 0));
}

/// `value_mapper` maps codes before a filter compares them.
#[tokio::test]
async fn value_mapper_maps_codes() {
    let r = run(
        "[{ id: grid, type: data_grid, fields: [{ name: c, type: string }],
            rows: [[M], [F], [M], [x]] },
          { id: map, type: value_mapper, field: c, default: other,
            map: [{ from: M, to: male }, { from: F, to: female }] },
          { id: male, type: filter_records, condition: { field: c, op: eq, value: male } },
          { id: ok, type: dummy }]",
        "[{ from: grid, to: map }, { from: map, to: male },
          { from: male, to: ok, port: \"true\" }]",
    )
    .await;
    assert_eq!(r.status, RunStatus::Succeeded, "{:?}", r.first_error());
    let c = counts(&r);
    assert_eq!(c[1], ("map", StepStatus::Succeeded, 4, 4));
    assert_eq!(c[3], ("ok", StepStatus::Succeeded, 2, 0));
}

/// `if_null` fills nulls before a filter compares them.
#[tokio::test]
async fn if_null_fills_nulls() {
    let r = run(
        "[{ id: grid, type: data_grid, fields: [{ name: q, type: integer }],
            rows: [[1], [null], [5]] },
          { id: fill, type: if_null, fields: [{ field: q, value: 0 }] },
          { id: zero, type: filter_records, condition: { field: q, op: eq, value: 0 } },
          { id: ok, type: dummy }]",
        "[{ from: grid, to: fill }, { from: fill, to: zero },
          { from: zero, to: ok, port: \"true\" }]",
    )
    .await;
    assert_eq!(r.status, RunStatus::Succeeded, "{:?}", r.first_error());
    let c = counts(&r);
    assert_eq!(c[1], ("fill", StepStatus::Succeeded, 3, 3));
    assert_eq!(c[3], ("ok", StepStatus::Succeeded, 1, 0));
}

/// `null_if` blanks placeholder values so `if_null` can fill them.
#[tokio::test]
async fn null_if_blanks_placeholders() {
    let r = run(
        "[{ id: grid, type: data_grid, fields: [{ name: c, type: string }],
            rows: [[N/A], [x], [N/A]] },
          { id: blank, type: null_if, fields: [{ field: c, value: N/A }] },
          { id: empty, type: filter_records, condition: { field: c, op: is_null } },
          { id: ok, type: dummy }]",
        "[{ from: grid, to: blank }, { from: blank, to: empty },
          { from: empty, to: ok, port: \"true\" }]",
    )
    .await;
    assert_eq!(r.status, RunStatus::Succeeded, "{:?}", r.first_error());
    let c = counts(&r);
    assert_eq!(c[1], ("blank", StepStatus::Succeeded, 3, 3));
    assert_eq!(c[3], ("ok", StepStatus::Succeeded, 2, 0));
}

/// `concat_fields` joins fields into one a filter can match.
#[tokio::test]
async fn concat_fields_joins_fields() {
    let r = run(
        "[{ id: grid, type: data_grid,
            fields: [{ name: a, type: string }, { name: n, type: integer }],
            rows: [[x, 1], [x, 2], [y, 1]] },
          { id: join, type: concat_fields, target: k, fields: [a, n], separator: \"-\" },
          { id: one, type: filter_records, condition: { field: k, op: eq, value: x-1 } },
          { id: ok, type: dummy }]",
        "[{ from: grid, to: join }, { from: join, to: one },
          { from: one, to: ok, port: \"true\" }]",
    )
    .await;
    assert_eq!(r.status, RunStatus::Succeeded, "{:?}", r.first_error());
    let c = counts(&r);
    assert_eq!(c[1], ("join", StepStatus::Succeeded, 3, 3));
    assert_eq!(c[3], ("ok", StepStatus::Succeeded, 1, 0));
}

/// `split_fields` splits a line into typed fields a filter can compare.
#[tokio::test]
async fn split_fields_splits_lines() {
    let r = run(
        "[{ id: grid, type: data_grid, fields: [{ name: line, type: string }],
            rows: [[a;1], [b;5], [c;7]] },
          { id: split, type: split_fields, field: line, separator: \";\",
            into: [{ name: code }, { name: qty, type: integer }] },
          { id: big, type: filter_records, condition: { field: qty, op: gt, value: 2 } },
          { id: ok, type: dummy }]",
        "[{ from: grid, to: split }, { from: split, to: big },
          { from: big, to: ok, port: \"true\" }]",
    )
    .await;
    assert_eq!(r.status, RunStatus::Succeeded, "{:?}", r.first_error());
    let c = counts(&r);
    assert_eq!(c[1], ("split", StepStatus::Succeeded, 3, 3));
    assert_eq!(c[3], ("ok", StepStatus::Succeeded, 2, 0));
}

/// `get_system_info` starts a flow with one record and stamps incoming ones.
#[tokio::test]
async fn get_system_info_stamps_records() {
    let r = run(
        "[{ id: info, type: get_system_info, fields: [{ name: cpus, info: cpu_count }] },
          { id: grid, type: data_grid, fields: [{ name: n, type: integer }], rows: [[1], [2]] },
          { id: stamp, type: get_system_info, fields: [{ name: pid, info: process_id }] },
          { id: any, type: filter_records, condition: { field: cpus, op: gt, value: 0 } },
          { id: mine, type: filter_records, condition: { field: pid, op: gt, value: 0 } },
          { id: one, type: dummy },
          { id: two, type: dummy }]",
        "[{ from: info, to: any }, { from: any, to: one, port: \"true\" },
          { from: grid, to: stamp }, { from: stamp, to: mine },
          { from: mine, to: two, port: \"true\" }]",
    )
    .await;
    assert_eq!(r.status, RunStatus::Succeeded, "{:?}", r.first_error());
    let c = counts(&r);
    assert_eq!(c[0], ("info", StepStatus::Succeeded, 0, 1));
    assert_eq!(c[2], ("stamp", StepStatus::Succeeded, 2, 2));
    assert_eq!(c[5], ("one", StepStatus::Succeeded, 1, 0));
    assert_eq!(c[6], ("two", StepStatus::Succeeded, 2, 0));
}

/// `get_variables` reads given values and built-ins through a real run.
#[tokio::test]
async fn get_variables_reads_run_values() {
    let src = "apiVersion: smeltd/v1\nkind: Pipeline\nname: p\nnodes:\n  - { id: vars, type: get_variables, fields: [{ name: n, variable: N, type: integer }, { name: who, variable: run.name }] }\n  - { id: big, type: filter_records, condition: { field: n, op: gt, value: 5 } }\n  - { id: one, type: dummy }\nlinks: [{ from: vars, to: big }, { from: big, to: one, port: \"true\" }]\n";
    let registry = Registry::builtin();
    let def = registry.load(src).expect("valid fixture");
    let ctx = RunContext::new()
        .with_process_env(std::iter::empty::<(String, String)>())
        .with_params([("N".to_owned(), serde_json::json!("7"))]);
    let r = crate::run_with(&registry, &def, &ctx, &CancellationToken::new())
        .await
        .expect("run");
    assert_eq!(r.status, RunStatus::Succeeded, "{:?}", r.first_error());
    let c = counts(&r);
    assert_eq!(c[0], ("vars", StepStatus::Succeeded, 0, 1));
    assert_eq!(c[2], ("one", StepStatus::Succeeded, 1, 0));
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
