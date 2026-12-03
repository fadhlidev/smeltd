//! Per-node throughput: each built-in node runs on its own (no pipeline, no
//! other node) over the same records, so a slowdown points at one node.
//!
//! Run `make bench` (or `cargo bench -p smeltd-engine --bench nodes`). To
//! compare against an earlier commit, save a baseline there with
//! `-- --save-baseline main` and run with `-- --baseline main` here.

use std::hint::black_box;
use std::sync::Arc;

use arrow_array::{ArrayRef, Date32Array, Float64Array, Int64Array, RecordBatch, StringArray};
use criterion::{BatchSize, Criterion, Throughput, criterion_group, criterion_main};
use serde_json::{Value, json};
use smeltd_engine::Registry;
use smeltd_engine::pipeline::{
    BATCH_ROWS, Node, run_detached, run_detached_after, run_detached_in_task, run_detached_info,
};
use smeltd_engine::registry::ConfigMap;
use smeltd_engine::result::TaskResult;
use tokio::runtime::Runtime;

/// Batches per run: enough that per-batch work dominates node start-up.
const BATCHES: usize = 8;

/// One node to measure.
struct Case {
    /// Node type.
    ty: &'static str,
    /// Its config.
    config: Value,
    /// Ports collected besides the main output.
    ports: &'static [&'static str],
}

/// Shorthand for a [`Case`] without ports.
fn case(ty: &'static str, config: Value) -> Case {
    Case {
        ty,
        config,
        ports: &[],
    }
}

/// Nodes that change or route incoming records, one config each that
/// touches the typical path (text, numbers, dates, nulls).
fn transforms() -> Vec<Case> {
    vec![
        case("dummy", json!({})),
        case("to_result", json!({})),
        case(
            "filter_records",
            json!({ "condition": { "field": "qty", "op": "gt", "value": 4 } }),
        ),
        Case {
            ty: "switch",
            config: json!({ "field": "code", "cases": [
                { "port": "a", "values": ["A"] },
                { "port": "b", "values": ["B", "C"] }
            ] }),
            ports: &["a", "b"],
        },
        case("write_to_log", json!({})),
        case("abort_pipeline", json!({ "threshold": u64::MAX })),
        case(
            "add_constants",
            json!({ "fields": [{ "name": "src", "value": "crm" }] }),
        ),
        case("add_sequence", json!({ "field": "seq" })),
        case(
            "select_values",
            json!({ "fields": [
                { "name": "id" },
                { "name": "price", "rename": "cost" },
                { "name": "qty", "type": "number" }
            ] }),
        ),
        case(
            "calculator",
            json!({ "fields": [{ "name": "total", "op": "mul", "a": "price", "b": "qty" }] }),
        ),
        case(
            "formula",
            json!({ "fields": [{ "name": "total", "expression": "price * qty + 1" }] }),
        ),
        case(
            "string_operations",
            json!({ "fields": [{ "field": "name", "trim": "both", "case": "upper" }] }),
        ),
        case(
            "replace_in_string",
            json!({ "fields": [{ "field": "name", "rules": [{ "search": "a", "with": "4" }] }] }),
        ),
        case(
            "value_mapper",
            json!({ "field": "code", "map": [
                { "from": "A", "to": "alpha" },
                { "from": "B", "to": "beta" }
            ] }),
        ),
        case(
            "if_null",
            json!({ "fields": [{ "field": "name", "value": "none" }] }),
        ),
        case(
            "null_if",
            json!({ "fields": [{ "field": "qty", "value": 0 }] }),
        ),
        case(
            "add_a_checksum",
            json!({ "target": "h", "fields": ["code", "id", "day"] }),
        ),
        case(
            "concat_fields",
            json!({ "target": "key", "fields": ["code", "id", "day"], "separator": "-" }),
        ),
        case(
            "number_range",
            json!({ "field": "price", "target": "band", "default": "other", "ranges": [
                { "upper": 10, "value": "low" },
                { "lower": 10, "upper": 100.5, "value": "mid" },
                { "lower": 100.5, "upper": 1000, "value": "high" }
            ] }),
        ),
        case(
            "split_fields",
            json!({ "field": "line", "separator": ";", "into": [
                { "name": "part" },
                { "name": "count", "type": "integer" },
                { "name": "on", "type": "date", "format": { "mask": "%d/%m/%Y" } }
            ] }),
        ),
        case(
            "split_field_to_records",
            json!({ "field": "line", "separator": ";", "target": "part", "index_field": "n" }),
        ),
        case(
            "get_system_info",
            json!({ "fields": [{ "name": "at", "info": "now" }] }),
        ),
        case(
            "get_variables",
            json!({ "fields": [{ "name": "run", "variable": "run.name" }] }),
        ),
        case(
            "sort",
            json!({ "fields": [{ "name": "qty", "order": "descending" }, { "name": "price" }] }),
        ),
        case("blocking", json!({})),
        case("detect_empty_stream", json!({})),
        case(
            "identify_last_record_in_a_stream",
            json!({ "field": "is_last" }),
        ),
        // Run on its own there is nothing to wait for: the pass-through cost.
        case("wait_for_nodes", json!({ "nodes": ["a"] })),
        case(
            "unique_rows_sorted",
            json!({ "fields": ["code"], "count_field": "n" }),
        ),
        case("unique_rows_hash", json!({ "fields": ["code", "qty"] })),
        case(
            "group_by",
            json!({ "group": ["id"], "aggregates": [{ "name": "t", "op": "sum", "field": "qty" }] }),
        ),
        case(
            "memory_group_by",
            json!({ "group": ["code"], "aggregates": [
                { "name": "t", "op": "sum", "field": "qty" },
                { "name": "p", "op": "average", "field": "price" },
                { "name": "n", "op": "count_rows" },
            ] }),
        ),
        case(
            "record_denormaliser",
            json!({ "group": ["id"], "key_field": "code", "sorted": true, "targets": [
                { "name": "a", "key_value": "A", "value_field": "qty", "type": "number" },
                { "name": "b", "key_value": "B", "value_field": "price", "aggregate": "sum" },
                { "name": "c", "key_value": "C", "value_field": "name" },
            ] }),
        ),
        case(
            "record_normaliser",
            json!({ "type_field": "kind", "groups": [
                { "value": "a", "fields": [
                    { "source": "price", "target": "amount" },
                    { "source": "name", "target": "text" },
                ] },
                { "value": "b", "fields": [
                    { "source": "qty", "target": "count" },
                    { "source": "line", "target": "text" },
                ] },
            ] }),
        ),
    ]
}

/// One batch of `rows` records: `id`, `name` (some null), `code`, `price`,
/// `qty` (some 0), `day` and `line` (`A;3;01/02/2024`-style text).
fn batch(rows: usize) -> RecordBatch {
    let codes = ["A", "B", "C", "D"];
    let id = Int64Array::from_iter_values((0..rows).map(|i| i as i64));
    let name = StringArray::from_iter(
        (0..rows).map(|i| (i % 10 != 0).then(|| format!("  name {i} alpha  "))),
    );
    let code = StringArray::from_iter_values((0..rows).map(|i| codes[i % 4]));
    let price = Float64Array::from_iter_values((0..rows).map(|i| i as f64 * 0.25));
    let qty = Int64Array::from_iter_values((0..rows).map(|i| (i % 9) as i64));
    let day = Date32Array::from_iter_values((0..rows).map(|i| 19_000 + (i % 365) as i32));
    let line = StringArray::from_iter_values(
        (0..rows).map(|i| format!("{};{};{:02}/02/2024", codes[i % 4], i % 9, 1 + i % 28)),
    );
    let cols: [(&str, ArrayRef); 7] = [
        ("id", Arc::new(id)),
        ("name", Arc::new(name)),
        ("code", Arc::new(code)),
        ("price", Arc::new(price)),
        ("qty", Arc::new(qty)),
        ("day", Arc::new(day)),
        ("line", Arc::new(line)),
    ];
    RecordBatch::try_from_iter(cols).expect("bench batch")
}

/// Builds a built-in node; panics on a bad bench config.
fn build(ty: &str, config: &Value) -> Box<dyn Node> {
    let config: ConfigMap = serde_json::from_value(config.clone()).expect("object config");
    Registry::builtin()
        .build_node("bench", ty, &config)
        .unwrap_or_else(|d| panic!("{ty}: {}", d.summary))
}

/// Single-threaded runtime: measures the node, not the scheduler.
fn runtime() -> Runtime {
    tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("runtime")
}

/// Measures every transform over [`BATCHES`] full batches. Node build and
/// input setup are outside the timing.
fn bench_transforms(c: &mut Criterion) {
    let rt = runtime();
    let input = vec![batch(BATCH_ROWS); BATCHES];
    let mut group = c.benchmark_group("transform");
    group.throughput(Throughput::Elements((BATCH_ROWS * BATCHES) as u64));
    for case in transforms() {
        // Fail fast with a clear message instead of timing an error path.
        rt.block_on(run_detached(
            build(case.ty, &case.config),
            Some(input.clone()),
            case.ports,
        ))
        .unwrap_or_else(|d| panic!("{}: {}", case.ty, d.summary));
        group.bench_function(case.ty, |b| {
            b.iter_batched(
                || (build(case.ty, &case.config), input.clone()),
                |(node, input)| black_box(rt.block_on(run_detached(node, Some(input), case.ports))),
                BatchSize::SmallInput,
            );
        });
    }
    group.finish();
}

/// Measures `merge_join`, `stream_lookup` and `merge_records_diff`: the
/// bench records, numbered across batches, matched with as many keys, one
/// match per record (the diff compares the records with themselves).
fn bench_joins(c: &mut Criterion) {
    let rt = runtime();
    let base = batch(BATCH_ROWS);
    // Ids go on across batches so both sides are sorted as a whole.
    let ids = |i: usize| -> ArrayRef {
        let ids = (i * BATCH_ROWS..(i + 1) * BATCH_ROWS).map(|n| n as i64);
        Arc::new(Int64Array::from_iter_values(ids))
    };
    let left: Vec<RecordBatch> = (0..BATCHES)
        .map(|i| {
            let mut cols = base.columns().to_vec();
            cols[0] = ids(i);
            RecordBatch::try_new(base.schema(), cols).expect("left batch")
        })
        .collect();
    let right: Vec<RecordBatch> = (0..BATCHES)
        .map(|i| RecordBatch::try_from_iter([("rid", ids(i))]).expect("right batch"))
        .collect();
    let config = json!({ "left_keys": ["id"], "right_keys": ["rid"] });
    let run = |node| {
        let info = vec![("left", left.clone()), ("right", right.clone())];
        rt.block_on(run_detached_info(node, None, info, &[]))
    };
    let done = run(build("merge_join", &config)).expect("merge_join");
    assert_eq!(done.rows(), BATCH_ROWS * BATCHES, "one match per record");
    let lookup =
        json!({ "keys": [{ "name": "id", "lookup": "rid" }], "values": [{ "field": "rid" }] });
    let looked = |node| {
        let info = vec![("lookup", right.clone())];
        rt.block_on(run_detached_info(node, Some(left.clone()), info, &[]))
    };
    let done = looked(build("stream_lookup", &lookup)).expect("stream_lookup");
    assert_eq!(done.rows(), BATCH_ROWS * BATCHES, "one match per record");
    let mut group = c.benchmark_group("join");
    group.throughput(Throughput::Elements((BATCH_ROWS * BATCHES) as u64));
    group.bench_function("merge_join", |b| {
        b.iter_batched(
            || build("merge_join", &config),
            |node| black_box(run(node)),
            BatchSize::SmallInput,
        );
    });
    group.bench_function("stream_lookup", |b| {
        b.iter_batched(
            || build("stream_lookup", &lookup),
            |node| black_box(looked(node)),
            BatchSize::SmallInput,
        );
    });
    let diff = |node| {
        let info = vec![("reference", left.clone())];
        rt.block_on(run_detached_info(node, Some(left.clone()), info, &[]))
    };
    let diff_config = json!({ "keys": ["id"] });
    let done = diff(build("merge_records_diff", &diff_config)).expect("merge_records_diff");
    assert_eq!(done.rows(), BATCH_ROWS * BATCHES, "every record identical");
    group.bench_function("merge_records_diff", |b| {
        b.iter_batched(
            || build("merge_records_diff", &diff_config),
            |node| black_box(diff(node)),
            BatchSize::SmallInput,
        );
    });
    group.finish();
    bench_cartesian(c, &rt, &left);
}

/// Measures `join_records_cartesian_product`: the bench records paired
/// with four other records; throughput counts the records sent.
fn bench_cartesian(c: &mut Criterion, rt: &Runtime, main: &[RecordBatch]) {
    let sizes: ArrayRef = Arc::new(StringArray::from(vec!["s", "m", "l", "xl"]));
    let other = vec![RecordBatch::try_from_iter([("size", sizes)]).expect("other batch")];
    let pairs = |node| {
        let info = vec![("other", other.clone())];
        rt.block_on(run_detached_info(node, Some(main.to_vec()), info, &[]))
    };
    let ty = "join_records_cartesian_product";
    let done = pairs(build(ty, &json!({}))).expect(ty);
    assert_eq!(
        done.rows(),
        BATCH_ROWS * BATCHES * 4,
        "four pairs per record"
    );
    let mut group = c.benchmark_group("join_cartesian");
    group.throughput(Throughput::Elements((BATCH_ROWS * BATCHES * 4) as u64));
    group.bench_function(ty, |b| {
        b.iter_batched(
            || build(ty, &json!({})),
            |node| black_box(pairs(node)),
            BatchSize::SmallInput,
        );
    });
    group.finish();
}

/// Measures `append_streams` (both halves of the bench records, one per
/// input) and the in-memory sources `data_grid` (grid parsed and sent;
/// parsing happens at build, so build is timed), `from_result` (the
/// previous task's records sent on), `get_files_from_result` (one record
/// per previous file) and `set_files_in_result` (one file added per record).
fn bench_streams(c: &mut Criterion) {
    let rt = runtime();
    let input = vec![batch(BATCH_ROWS); BATCHES];
    let (head, tail) = input.split_at(BATCHES / 2);
    let mut group = c.benchmark_group("stream");
    group.throughput(Throughput::Elements((BATCH_ROWS * BATCHES) as u64));
    let append = |node| {
        let info = vec![("head", head.to_vec()), ("tail", tail.to_vec())];
        rt.block_on(run_detached_info(node, None, info, &[]))
    };
    let done = append(build("append_streams", &json!({}))).expect("append_streams");
    assert_eq!(done.rows(), BATCH_ROWS * BATCHES, "every record once");
    group.bench_function("append_streams", |b| {
        b.iter_batched(
            || build("append_streams", &json!({})),
            |node| black_box(append(node)),
            BatchSize::SmallInput,
        );
    });
    let rows: Vec<Value> = (0..BATCH_ROWS * BATCHES)
        .map(|i| {
            json!([
                i,
                format!("name {i}"),
                format!("{}.25", i % 1000),
                "2024-03-01"
            ])
        })
        .collect();
    let grid = json!({ "fields": [
        { "name": "id", "type": "integer" },
        { "name": "name" },
        { "name": "amount", "type": "number" },
        { "name": "day", "type": "date" }
    ], "rows": rows });
    let config: ConfigMap = serde_json::from_value(grid).expect("object config");
    group.bench_function("data_grid", |b| {
        b.iter(|| {
            let node = Registry::builtin()
                .build_node("bench", "data_grid", black_box(&config))
                .expect("data_grid");
            black_box(rt.block_on(run_detached(node, None, &[])))
        });
    });
    let done = rt
        .block_on(run_detached_after(
            build("from_result", &json!({})),
            input.clone(),
            &[],
        ))
        .expect("from_result");
    assert_eq!(done.rows(), BATCH_ROWS * BATCHES, "every previous record");
    group.bench_function("from_result", |b| {
        b.iter_batched(
            || (build("from_result", &json!({})), input.clone()),
            |(node, input)| black_box(rt.block_on(run_detached_after(node, input, &[]))),
            BatchSize::SmallInput,
        );
    });
    let files: Vec<std::path::PathBuf> = (0..BATCH_ROWS * BATCHES)
        .map(|i| format!("/data/in/part-{i}.csv").into())
        .collect();
    let previous = || TaskResult {
        files: files.clone(),
        ..TaskResult::default()
    };
    let listed = |node, previous| rt.block_on(run_detached_in_task(node, None, previous, &[]));
    let done = listed(build("get_files_from_result", &json!({})), previous())
        .expect("get_files_from_result");
    assert_eq!(done.0.rows(), BATCH_ROWS * BATCHES, "every previous file");
    group.bench_function("get_files_from_result", |b| {
        b.iter_batched(
            || (build("get_files_from_result", &json!({})), previous()),
            |(node, previous)| black_box(listed(node, previous)),
            BatchSize::SmallInput,
        );
    });
    let named: Vec<RecordBatch> = files
        .chunks(BATCH_ROWS)
        .map(|c| {
            let path: ArrayRef = Arc::new(StringArray::from_iter_values(
                c.iter().map(|p| p.display().to_string()),
            ));
            RecordBatch::try_from_iter([("path", path)]).expect("batch")
        })
        .collect();
    let set = json!({ "field": "path" });
    let kept = |node, input| {
        rt.block_on(run_detached_in_task(
            node,
            Some(input),
            TaskResult::default(),
            &[],
        ))
    };
    let done =
        kept(build("set_files_in_result", &set), named.clone()).expect("set_files_in_result");
    assert_eq!(done.1.files.len(), BATCH_ROWS * BATCHES, "every file added");
    group.bench_function("set_files_in_result", |b| {
        b.iter_batched(
            || (build("set_files_in_result", &set), named.clone()),
            |(node, input)| black_box(kept(node, input)),
            BatchSize::SmallInput,
        );
    });
    group.finish();
}

/// Measures the record sources at the same record count.
fn bench_sources(c: &mut Criterion) {
    let rt = runtime();
    let rows = BATCH_ROWS * BATCHES;
    let mut group = c.benchmark_group("source");
    group.throughput(Throughput::Elements(rows as u64));
    let config = json!({ "limit": rows });
    group.bench_function("generate_records", |b| {
        b.iter_batched(
            || build("generate_records", &config),
            |node| black_box(rt.block_on(run_detached(node, None, &[]))),
            BatchSize::SmallInput,
        );
    });
    let file = csv_file(rows);
    let config = json!({ "file": file, "fields": [
        { "name": "id", "type": "integer" },
        { "name": "name" },
        { "name": "amount", "type": "number" },
        { "name": "day", "type": "date", "format": { "mask": "%d/%m/%Y" } }
    ] });
    group.bench_function("csv_file_input", |b| {
        b.iter_batched(
            || build("csv_file_input", &config),
            |node| black_box(rt.block_on(run_detached(node, None, &[]))),
            BatchSize::SmallInput,
        );
    });
    let file = fixed_file(rows);
    let config = json!({ "file": file, "format": "fixed", "header": false, "fields": [
        { "name": "id", "type": "integer", "width": 8 },
        { "name": "name", "width": 12 },
        { "name": "amount", "type": "number", "width": 8 },
        { "name": "day", "type": "date", "width": 8, "format": { "mask": "%Y%m%d" } }
    ] });
    group.bench_function("text_file_input", |b| {
        b.iter_batched(
            || build("text_file_input", &config),
            |node| black_box(rt.block_on(run_detached(node, None, &[]))),
            BatchSize::SmallInput,
        );
    });
    let config = json!({ "file": json_file(rows), "fields": [
        { "name": "id", "path": "$[*].id", "type": "integer" },
        { "name": "name", "path": "$[*].name" },
        { "name": "amount", "path": "$[*].amount", "type": "number" },
        { "name": "day", "path": "$[*].day", "type": "date" }
    ] });
    group.bench_function("json_input", |b| {
        b.iter_batched(
            || build("json_input", &config),
            |node| black_box(rt.block_on(run_detached(node, None, &[]))),
            BatchSize::SmallInput,
        );
    });
    let config = json!({ "file": excel_file(rows), "header": false, "fields": [
        { "name": "id", "type": "integer" },
        { "name": "name" },
        { "name": "amount", "type": "number" },
        { "name": "day", "type": "date" }
    ] });
    group.bench_function("excel_input", |b| {
        b.iter_batched(
            || build("excel_input", &config),
            |node| black_box(rt.block_on(run_detached(node, None, &[]))),
            BatchSize::SmallInput,
        );
    });
    group.finish();
}

/// Writes a workbook of `rows` records (id, name, amount, day as a date
/// cell) to the temp folder and returns its path.
fn excel_file(rows: usize) -> String {
    use rust_xlsxwriter::{ExcelDateTime, Format, Workbook};
    let mut wb = Workbook::new();
    let ws = wb.add_worksheet();
    let day = Format::new().set_num_format("yyyy-mm-dd");
    for (i, r) in (0..rows).zip(0u32..) {
        let date = ExcelDateTime::from_ymd(2024, 3, (i % 28 + 1) as u8).expect("date");
        ws.write_number(r, 0, i as f64).expect("cell");
        ws.write_string(r, 1, format!("name {}", i % 10_000))
            .expect("cell");
        ws.write_number(r, 2, (i % 1000) as f64 + 0.25)
            .expect("cell");
        ws.write_datetime_with_format(r, 3, &date, &day)
            .expect("cell");
    }
    let path = std::env::temp_dir().join(format!("smeltd-bench-{}.xlsx", std::process::id()));
    std::fs::write(&path, wb.save_to_buffer().expect("save")).expect("write bench file");
    path.to_string_lossy().into_owned()
}

/// Writes a JSON array of `rows` objects (id, name, amount, day) to the
/// temp folder and returns its path.
fn json_file(rows: usize) -> String {
    let body: Vec<serde_json::Value> = (0..rows)
        .map(|i| {
            json!({
                "id": i,
                "name": format!("name {}", i % 10_000),
                "amount": (i % 1000) as f64 + 0.25,
                "day": format!("2024-03-{:02}", i % 28 + 1)
            })
        })
        .collect();
    let path = std::env::temp_dir().join(format!("smeltd-bench-{}.json", std::process::id()));
    std::fs::write(&path, serde_json::Value::Array(body).to_string()).expect("write bench file");
    path.to_string_lossy().into_owned()
}

/// Writes a fixed-width text file of `rows` records (id 8, name 12,
/// amount 8, day 8 characters) to the temp folder and returns its path.
fn fixed_file(rows: usize) -> String {
    use std::fmt::Write as _;
    let mut body = String::new();
    for i in 0..rows {
        let _ = writeln!(
            body,
            "{i:>8}{:<12}{:>8}202403{:02}",
            format!("name {}", i % 10_000),
            format!("{}.25", i % 1000),
            i % 28 + 1
        );
    }
    let path = std::env::temp_dir().join(format!("smeltd-bench-{}.txt", std::process::id()));
    std::fs::write(&path, body).expect("bench file");
    path.to_str().expect("utf-8 temp path").to_owned()
}

/// Writes a CSV file of `rows` records (id, name, amount, day) to the temp
/// folder and returns its path.
fn csv_file(rows: usize) -> String {
    use std::fmt::Write as _;
    let mut body = String::from("id,name,amount,day\n");
    for i in 0..rows {
        let _ = writeln!(
            body,
            "{i},\"name {i}\",{}.25,{:02}/03/2024",
            i % 1000,
            i % 28 + 1
        );
    }
    let path = std::env::temp_dir().join(format!("smeltd-bench-{}.csv", std::process::id()));
    std::fs::write(&path, body).expect("bench file");
    path.to_str().expect("utf-8 temp path").to_owned()
}

/// Measures the file writers over [`BATCHES`] full batches, into a file
/// replaced on every run.
fn bench_sinks(c: &mut Criterion) {
    let rt = runtime();
    let input = vec![batch(BATCH_ROWS); BATCHES];
    let file = std::env::temp_dir().join(format!("smeltd-bench-out-{}.csv", std::process::id()));
    let mut group = c.benchmark_group("sink");
    group.throughput(Throughput::Elements((BATCH_ROWS * BATCHES) as u64));
    let config = json!({ "file": file.to_string_lossy(), "fields": [
        { "name": "id" },
        { "name": "name" },
        { "name": "price", "format": { "mask": "#,##0.00" } },
        { "name": "day", "format": { "mask": "%d/%m/%Y" } }
    ] });
    group.bench_function("text_file_output", |b| {
        b.iter_batched(
            || (build("text_file_output", &config), input.clone()),
            |(node, input)| black_box(rt.block_on(run_detached(node, Some(input), &[]))),
            BatchSize::SmallInput,
        );
    });
    let json_file = file.with_extension("json");
    let config = json!({ "file": json_file.to_string_lossy() });
    group.bench_function("json_output", |b| {
        b.iter_batched(
            || (build("json_output", &config), input.clone()),
            |(node, input)| black_box(rt.block_on(run_detached(node, Some(input), &[]))),
            BatchSize::SmallInput,
        );
    });
    let xlsx_file = file.with_extension("xlsx");
    let config = json!({ "file": xlsx_file.to_string_lossy() });
    group.bench_function("excel_output", |b| {
        b.iter_batched(
            || (build("excel_output", &config), input.clone()),
            |(node, input)| black_box(rt.block_on(run_detached(node, Some(input), &[]))),
            BatchSize::SmallInput,
        );
    });
    group.finish();
    let _ = std::fs::remove_file(file);
    let _ = std::fs::remove_file(json_file);
    let _ = std::fs::remove_file(xlsx_file);
}

/// `set_variables` takes one record by design: measures the per-run cost.
fn bench_set_variables(c: &mut Criterion) {
    let rt = runtime();
    let config = json!({ "variables": [
        { "field": "name", "variable": "NAME" },
        { "field": "price", "variable": "PRICE" }
    ] });
    let input = vec![batch(2).slice(1, 1)];
    let mut group = c.benchmark_group("single");
    group.throughput(Throughput::Elements(1));
    group.bench_function("set_variables", |b| {
        b.iter_batched(
            || (build("set_variables", &config), input.clone()),
            |(node, input)| black_box(rt.block_on(run_detached(node, Some(input), &[]))),
            BatchSize::SmallInput,
        );
    });
    group.finish();
}

criterion_group!(
    benches,
    bench_transforms,
    bench_sources,
    bench_sinks,
    bench_set_variables,
    bench_joins,
    bench_streams
);
criterion_main!(benches);
