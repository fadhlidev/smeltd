//! Executor overhead: whole definitions through [`smeltd_engine::run_with`],
//! so channels, task spawns, copies, counters and the workflow scheduler are
//! measured together. Node work is kept near zero (`generate_records` hands
//! out clones of one batch, `dummy` passes it on), so a slowdown here points
//! at the executor, not at a node. Per-node throughput lives in `nodes`.
//!
//! Run `make bench BENCH_ARGS=engine/`.

use std::fmt::Write as _;
use std::hint::black_box;

use criterion::{Criterion, Throughput, criterion_group, criterion_main};
use smeltd_engine::{Registry, RunContext, RunStatus};
use smeltd_spec::Definition;
use tokio::runtime::Runtime;
use tokio_util::sync::CancellationToken;

/// Records per pipeline run: enough batches that start-up is a small share.
const RECORDS: u64 = 1_000_000;

/// Multi-threaded runtime, like `smeltd run`, so node tasks run in parallel.
fn runtime() -> Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .build()
        .expect("runtime")
}

/// Pipeline YAML: `generate_records` followed by a chain of `hops` `dummy`
/// nodes, each running in `copies` copies.
fn chain(hops: usize, copies: usize) -> String {
    let mut y = format!(
        "apiVersion: smeltd/v1\nkind: Pipeline\nname: chain\nnodes:\n  \
         - {{ id: n0, type: generate_records, limit: {RECORDS}, \
         fields: [{{ name: id, type: integer, value: 1 }}] }}\n"
    );
    for i in 1..=hops {
        writeln!(y, "  - {{ id: n{i}, type: dummy, copies: {copies} }}").expect("write");
    }
    y.push_str("links:\n");
    for i in 1..=hops {
        writeln!(y, "  - {{ from: n{}, to: n{i} }}", i - 1).expect("write");
    }
    y
}

/// Workflow YAML: `start` followed by `tasks` `dummy` tasks in a line.
fn line_of_tasks(tasks: usize) -> String {
    let mut y = String::from(
        "apiVersion: smeltd/v1\nkind: Workflow\nname: line\ntasks:\n  \
         - { id: t0, type: start }\n",
    );
    for i in 1..=tasks {
        writeln!(y, "  - {{ id: t{i}, type: dummy }}").expect("write");
    }
    y.push_str("edges:\n");
    for i in 1..=tasks {
        writeln!(y, "  - {{ from: t{}, to: t{i} }}", i - 1).expect("write");
    }
    y
}

/// Runs `def` once and checks it succeeded, so a broken bench fails loudly
/// instead of timing an error path.
fn run(rt: &Runtime, registry: &Registry, def: &Definition) {
    let report = rt
        .block_on(smeltd_engine::run_with(
            registry,
            def,
            &RunContext::new(),
            &CancellationToken::new(),
        ))
        .expect("bench definition runs");
    assert_eq!(report.status, RunStatus::Succeeded, "{}", report.name);
    black_box(report);
}

/// Pipelines of growing length and copies: cost per link and per copy.
fn bench_pipelines(c: &mut Criterion) {
    let rt = runtime();
    let registry = Registry::builtin();
    let mut group = c.benchmark_group("engine");
    group.throughput(Throughput::Elements(RECORDS));
    for (hops, copies) in [(1, 1), (4, 1), (4, 4)] {
        let def = Definition::from_yaml(&chain(hops, copies)).expect("chain definition");
        run(&rt, &registry, &def);
        group.bench_function(format!("pipeline_{hops}x{copies}"), |b| {
            b.iter(|| run(&rt, &registry, &def));
        });
    }
    // Hash partitioning: every batch is split between 4 copies by key.
    let partitioned = format!(
        "apiVersion: smeltd/v1\nkind: Pipeline\nname: partitioned\nnodes:\n  \
         - {{ id: gen, type: generate_records, limit: {RECORDS} }}\n  \
         - {{ id: seq, type: add_sequence, field: id }}\n  \
         - {{ id: mid, type: dummy, copies: 4, partition_by: [id] }}\n\
         links:\n  - {{ from: gen, to: seq }}\n  - {{ from: seq, to: mid }}\n"
    );
    let def = Definition::from_yaml(&partitioned).expect("partitioned definition");
    run(&rt, &registry, &def);
    group.bench_function("pipeline_partitioned_x4", |b| {
        b.iter(|| run(&rt, &registry, &def));
    });
    group.finish();
}

/// A workflow of 20 tasks: scheduler cost per task.
fn bench_workflow(c: &mut Criterion) {
    let rt = runtime();
    let registry = Registry::builtin();
    let def = Definition::from_yaml(&line_of_tasks(20)).expect("workflow definition");
    run(&rt, &registry, &def);
    let mut group = c.benchmark_group("engine");
    group.throughput(Throughput::Elements(21));
    group.bench_function("workflow_20_tasks", |b| {
        b.iter(|| run(&rt, &registry, &def))
    });
    group.finish();
}

/// Node types of the sub-pipeline bench: callers, child input, child output.
const SUB: [&str; 4] = [
    "sub_pipeline",
    "sub_pipeline_simple",
    "sub_pipeline_input",
    "sub_pipeline_output",
];

/// The `chain(1, 1)` records sent through each caller whose child is input,
/// `dummy`, output: the cost of crossing into a child and back. The
/// `sub_pipeline_simple` caller also renames `id` on the way in and back.
fn bench_sub_pipeline(c: &mut Criterion) {
    let [plain, simple, input, output] = SUB;
    let dir = std::env::temp_dir().join(format!("smeltd-bench-sub-{}", std::process::id()));
    std::fs::create_dir_all(&dir).expect("bench dir");
    std::fs::write(
        dir.join("child.pipeline.yaml"),
        format!(
            "apiVersion: smeltd/v1\nkind: Pipeline\nname: child\nnodes:\n  \
             - {{ id: i, type: {input} }}\n  - {{ id: d, type: dummy }}\n  \
             - {{ id: o, type: {output} }}\nlinks: [{{ from: i, to: d }}, {{ from: d, to: o }}]\n"
        ),
    )
    .expect("child file");
    let rt = runtime();
    let registry = Registry::builtin();
    let ctx = RunContext::new().with_definition_dir(&dir);
    let mut group = c.benchmark_group("engine");
    group.throughput(Throughput::Elements(RECORDS));
    for (caller, extra) in [
        (plain, ""),
        (
            simple,
            ", inputs: [{ field: id, as: key }], outputs: [{ field: key, as: id }]",
        ),
    ] {
        let y = chain(1, 1).replace(
            "links:\n",
            &format!("  - {{ id: s, type: {caller}, pipeline: child.pipeline.yaml{extra} }}\nlinks:\n  - {{ from: n1, to: s }}\n"),
        );
        let def = Definition::from_yaml(&y).expect("sub definition");
        let go = || {
            let report = rt
                .block_on(smeltd_engine::run_with(
                    &registry,
                    &def,
                    &ctx,
                    &CancellationToken::new(),
                ))
                .expect("sub definition runs");
            assert_eq!(report.status, RunStatus::Succeeded, "{report:?}");
            black_box(report);
        };
        go();
        group.bench_function(caller, |b| b.iter(go));
    }
    group.finish();
}

/// Child runs per executor bench: each run gets `RECORDS / RUNS` records.
const RUNS: u64 = 1_000;

/// `RECORDS` records through each executor in groups of `RECORDS / RUNS`:
/// the cost of starting a child run per group. The pipeline child reads
/// the group and hands it back; the workflow child hands it straight back.
fn bench_executors(c: &mut Criterion) {
    let dir = std::env::temp_dir().join(format!("smeltd-bench-exec-{}", std::process::id()));
    std::fs::create_dir_all(&dir).expect("bench dir");
    std::fs::write(
        dir.join("child.pipeline.yaml"),
        "apiVersion: smeltd/v1\nkind: Pipeline\nname: child\nnodes:\n  \
         - { id: r, type: from_result }\n  - { id: o, type: to_result }\n\
         links: [{ from: r, to: o }]\n",
    )
    .expect("child pipeline");
    std::fs::write(
        dir.join("child.workflow.yaml"),
        "apiVersion: smeltd/v1\nkind: Workflow\nname: child\ntasks:\n  \
         - { id: s, type: start }\nedges: []\n",
    )
    .expect("child workflow");
    let rt = runtime();
    let registry = Registry::builtin();
    let ctx = RunContext::new().with_definition_dir(&dir);
    let mut group = c.benchmark_group("engine");
    group.throughput(Throughput::Elements(RECORDS));
    for (ty, key, ext) in [
        ("pipeline_executor", "pipeline", "pipeline"),
        ("workflow_executor", "workflow", "workflow"),
    ] {
        let y = chain(1, 1).replace(
            "links:\n",
            &format!(
                "  - {{ id: e, type: {ty}, {key}: child.{ext}.yaml, group_size: {} }}\n\
                 links:\n  - {{ from: n1, to: e }}\n",
                RECORDS / RUNS
            ),
        );
        let def = Definition::from_yaml(&y).expect("executor definition");
        let go = || {
            let report = rt
                .block_on(smeltd_engine::run_with(
                    &registry,
                    &def,
                    &ctx,
                    &CancellationToken::new(),
                ))
                .expect("executor definition runs");
            assert_eq!(report.status, RunStatus::Succeeded, "{report:?}");
            black_box(report);
        };
        go();
        group.bench_function(ty, |b| b.iter(go));
    }
    group.finish();
}

/// A `template_injection` filling in `limit` and the fields of a template's
/// `generate_records` from one metadata record, which then sends `RECORDS`
/// records back: loading, filling in and checking the template per run.
fn bench_template_injection(c: &mut Criterion) {
    let dir = std::env::temp_dir().join(format!("smeltd-bench-inject-{}", std::process::id()));
    std::fs::create_dir_all(&dir).expect("bench dir");
    std::fs::write(
        dir.join("t.pipeline.yaml"),
        "apiVersion: smeltd/v1\nkind: Pipeline\nname: t\nnodes:\n  \
         - { id: g, type: generate_records }\n  - { id: o, type: sub_pipeline_output }\n\
         links: [{ from: g, to: o }]\n",
    )
    .expect("template");
    let y = format!(
        "apiVersion: smeltd/v1\nkind: Pipeline\nname: p\nnodes:\n  \
         - {{ id: m, type: data_grid, fields: [{{ name: f }}, {{ name: n, type: integer }}], rows: [[x, {RECORDS}]] }}\n  \
         - {{ id: i, type: template_injection, template: t.pipeline.yaml, inject: [{{ node: g, key: limit, field: n }}, {{ node: g, key: fields, each: {{ name: f, value: f }} }}] }}\n\
         links: [{{ from: m, to: i }}]\n"
    );
    let def = Definition::from_yaml(&y).expect("inject definition");
    let rt = runtime();
    let registry = Registry::builtin();
    let ctx = RunContext::new().with_definition_dir(&dir);
    let go = || {
        let report = rt
            .block_on(smeltd_engine::run_with(
                &registry,
                &def,
                &ctx,
                &CancellationToken::new(),
            ))
            .expect("inject definition runs");
        assert_eq!(report.status, RunStatus::Succeeded, "{report:?}");
        black_box(report);
    };
    go();
    let mut group = c.benchmark_group("engine");
    group.throughput(Throughput::Elements(RECORDS));
    group.bench_function("template_injection", |b| b.iter(go));
    group.finish();
}

/// Reading and checking a definition: what `smeltd validate` and every run
/// pay before any record moves.
fn bench_load(c: &mut Criterion) {
    let src = chain(20, 1);
    let registry = Registry::builtin();
    let mut group = c.benchmark_group("engine");
    group.bench_function("load_and_check_21_nodes", |b| {
        b.iter(|| {
            let def = Definition::from_yaml(black_box(&src)).expect("parses");
            black_box(registry.diagnose(&def));
        });
    });
    group.finish();
}

criterion_group!(
    benches,
    bench_pipelines,
    bench_sub_pipeline,
    bench_executors,
    bench_template_injection,
    bench_workflow,
    bench_load
);
criterion_main!(benches);
