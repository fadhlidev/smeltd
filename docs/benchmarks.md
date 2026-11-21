# Benchmarks

Numbers come from the `release` profile (`lto = "fat"`, `codegen-units = 1`, `panic = "abort"`).
Budgets are in `backend/AGENTS.md` → Performance.

## How to measure

| Command | What | Tool |
|---|---|---|
| `make bench` | Per-node throughput (`nodes`), executor (`engine`), database nodes (`database`, `dialects`, need a container engine) | criterion, `bench` profile |
| `make bench-save` / `make bench-compare` | Save a baseline on one commit, fail when another is > 5% slower | criterion |
| `make bench-e2e` | Release binary on real pipelines in `backend/benches/e2e/`: startup, validate, pass-through, CSV → filter → CSV, plus a hand-written `csv` crate program doing the same CSV job (`benches/e2e/ratio.sh` fails below 80% of its speed) | hyperfine (wall clock, peak RSS) |
| `make bench-pg` | Release binary: CSV (10 M records) → filter → PostgreSQL in a throwaway container (`benches/e2e/pg.sh`), next to psql's own `\copy` of the kept records; fails when the table doesn't hold exactly the records the filter keeps | hyperfine, podman/docker, psql |
| `make bench-budget` | Release binary against the resource budgets: `--version` cold start, `serve` until `/healthz` answers, idle server RSS, peak RSS of CSV → filter → CSV on 10 M vs 1 M records (must not grow with input). CI runs it after `bench-against` | hyperfine, curl, `/proc` |
| `make bench-against BASE=main` | Everything, working tree vs `BASE`, back to back on one machine; fails on > 5% slower. CI (`.github/workflows/bench.yml`) runs this on every pull request | both |

Criterion bench names are `group/name` (e.g. `transform/filter_records`,
`engine/pipeline_4x4`); filter with `BENCH_ARGS`. End-to-end results land in
`backend/target/e2e/*.json` (hyperfine JSON plus `name` and `records`);
`benches/e2e/compare.sh BASE_DIR HEAD_DIR` compares two runs and counts a
bench as slower only when the median grew by more than 5% and by more than
both runs' standard deviations together. Keep `BENCH_TMPDIR` on the same
disk between runs: file benches measure the disk too. Linking the release
binary with fat LTO needs about 6 GB of RAM; on smaller machines set
`CARGO_PROFILE_RELEASE_LTO=thin` for both sides of a comparison.

## Baseline — Phase 0 scaffold (2026-11-15)

Host: Arch Linux 7.2.6, native (no container). Python `perf_counter`, wall clock, median of N runs.

| Metric | Result | Budget | Runs |
|---|---|---|---|
| Binary size (stripped) | 2.3 MB | — | 1 |
| `smeltd --version` cold start | 5.1 ms | < 20 ms | 30 |
| `smeltd validate examples/hello.pipeline.yaml` | 5.8 ms | < 20 ms | 30 |
| `smeltd serve` → first `/healthz` 200 | 4.1 ms | < 100 ms | 5 |
| Idle server RSS | 4.9 MB | < 30 MB | 1 |

## Batch format — columnar vs row records (2026-11-16)

Throwaway probe, release profile, N = 10 000 000 records with three fields
(`id` Int64, `name` Utf8, `amount` Float64). Row records were
`Vec<Vec<Value>>` with a small-string type; columnar was Apache Arrow
`RecordBatch` (arrow-rs 60).

| Operation | Row records | Arrow `RecordBatch` | Gap |
|---|---|---|---|
| Pass-through | 1–6 M rec/s | 279–3400 M rec/s | > 50× |
| Filter | 5–10 M rec/s | 60–110 M rec/s | ~10× |
| Sort | — | — | ~4.5× |
| Lookup | — | — | ~10× |
| Memory | 1× | ~⅓× | |

Row records miss the 5 M rec/s pass-through budget, so every node exchanges
Arrow `RecordBatch`es. Batches of 8192 rows were fastest (vs 1024).

## Executor — first end-to-end run (2026-11-16)

`smeltd run` on `generate_records` (3 fields, 100 000 000 records) → `write_to_log`
at `debug` (filtered out), native, wall clock, 3 runs.

| Metric | Result | Budget |
|---|---|---|
| 100 M records, 2 nodes, whole process | 13–15 ms | ≥ 5 M rec/s/core |
| Binary size | 4.2 MB | — |
| `smeltd validate examples/*.yaml` | 7 ms | < 20 ms |

The generator hands out clones of one shared batch, so this measures the
executor (channels, task switches, counters) rather than data work. Per-node
benches are in `crates/smeltd-engine/benches/` (criterion).

## Node throughput — every node (2026-11-20)

`make bench` on the dev laptop (Ryzen 3 5300U, 4 cores, powersave governor;
runs swing 20–40%). 1 024 000 records (125 batches × 8192) per run, criterion
median, records per second. Database rows run against local containers
(Postgres 17, MySQL 8.4, SQL Server 2022) over loopback.
Nodes that hand on a shared batch untouched (`dummy`, `write_to_log` at a
filtered level) measure the executor more than data work.

A test (`registry::bench_coverage`) fails when a registered node is named by
no bench, so a new node cannot land without one.

### In-memory transforms & streams

| Bench | rec/s |
|---|---|
| `join/merge_join` | 9.1 M |
| `join/stream_lookup` | 4.4 M |
| `single/set_variables` | 6.8 K |
| `stream/append_streams` | 738.1 M |
| `stream/data_grid` | 702.4 K |
| `stream/from_result` | 778.0 M |
| `transform/abort_pipeline` | 809.8 M |
| `transform/add_constants` | 651.4 M |
| `transform/add_sequence` | 237.4 M |
| `transform/calculator` | 287.4 M |
| `transform/concat_fields` | 3.9 M |
| `transform/dummy` | 973.2 M |
| `transform/filter_records` | 454.6 M |
| `transform/formula` | 159.0 M |
| `transform/get_system_info` | 593.2 M |
| `transform/get_variables` | 392.1 M |
| `transform/group_by` | 5.2 M |
| `transform/if_null` | 61.9 M |
| `transform/memory_group_by` | 16.1 M |
| `transform/null_if` | 373.4 M |
| `transform/replace_in_string` | 18.5 M |
| `transform/select_values` | 310.9 M |
| `transform/sort` | 3.1 M |
| `transform/split_fields` | 3.1 M |
| `transform/string_operations` | 46.0 M |
| `transform/switch` | 19.5 M |
| `transform/unique_rows_hash` | 22.3 M |
| `transform/unique_rows_sorted` | 11.1 M |
| `transform/value_mapper` | 13.6 M |
| `transform/write_to_log` | 696.5 M |

### Files

| Bench | rec/s |
|---|---|
| `sink/excel_output` | 106.3 K |
| `sink/json_output` | 1.3 M |
| `sink/text_file_output` | 495.6 K |
| `source/csv_file_input` | 1.7 M |
| `source/excel_input` | 211.8 K |
| `source/generate_records` | 574.9 M |
| `source/json_input` | 346.2 K |
| `source/text_file_input` | 2.0 M |

### PostgreSQL

| Bench | rec/s |
|---|---|
| `lookup/database_lookup` | 117.1 K |
| `script/execute_sql_script` | 2.1 K (21 K since one call per batch, keyed table) |
| `sink/delete` | 122.9 K |
| `sink/table_output` | 644.7 K |
| `sink/update` | 40.9 K |
| `sink/upsert` | 71.9 K |
| `source/table_input` | 851.3 K |

### Other databases

| Bench | rec/s |
|---|---|
| `mysql/database_lookup` | 64.9 K |
| `mysql/execute_sql_script` | 3.4 K |
| `mysql/table_output` | 31.6 K |
| `mysql/upsert` | 39.7 K |
| `sqlite/database_lookup` | 191.2 K |
| `sqlite/execute_sql_script` | 33.9 K |
| `sqlite/table_output` | 468.8 K |
| `sqlite/upsert` | 151.1 K |
| `sqlserver/database_lookup` | 5.9 K |
| `sqlserver/execute_sql_script` | 0.9 K |
| `sqlserver/table_output` | 4.3 K |
| `sqlserver/upsert` | 2.3 K |

Since this table: SQL Server writes use bulk load (`table_output` 4.3 K →
185 K, `upsert` 2.3 K → 61 K) and PostgreSQL `execute_sql_script` with
`each_record` runs a whole batch per call. On the other databases that mode
still costs one round trip per record.

## Resource budgets (2026-11-21)

`benches/e2e/budget.sh` on the dev laptop, release binary (thin LTO), native.
Memory against input size: `csv_filter_csv` (keeps ~55% of the records),
peak RSS from `/proc` (`VmHWM`), input made by `make_csv.pipeline.yaml`.

| Metric | Result | Budget |
|---|---|---|
| `smeltd --version` cold start (median of 30) | 10.2 ms | < 20 ms |
| `smeltd serve` → first `/healthz` answer (median of 5) | 16.5 ms | < 100 ms |
| Idle server RSS | 12.2 MB | < 30 MB |
| Peak RSS growth, 10 M vs 1 M records | +1.9% | < 25% |

| Input | Records | Peak RSS | Wall clock |
|---|---|---|---|
| 23 MB | 1 M | 25.4 MB | < 1 s |
| 238 MB | 10 M | 25.9 MB | < 1 s |
| 10 GB | 400 M | 31.4 MB | 369 s |

Memory stays flat: batches stream through bounded channels, so a 10 GB file
needs the same few batches in flight as a small one.

Allocator: mimalloc 0.1.52 (v3 and v2) was measured against the system
allocator on the same binary, two interleaved rounds of `make bench-e2e`.
v3 ran at the same speed with three times the peak RSS (CSV → filter → CSV
21 → 72 MB, startup 10 → 18 MB); v2 was slower and larger still. The engine
reuses batch buffers instead of allocating per record, so the allocator is
not a bottleneck; the system allocator stays.

Static (musl) binary from `make dist` is the exception. musl's malloc made
CSV → filter → CSV (1 M records, 20 hyperfine runs, interleaved) 469 ms
against 264 ms for the glibc build. With mimalloc as the global allocator,
enabled only for `target_env = "musl"`, it runs in 348 ms at 70 MB peak RSS
(glibc build: 62 MB); startup is 7 ms against 9 ms. Output is byte-identical.
Container images keep the glibc build; the static binary is for hosts
without a container engine.

## Throughput targets (2026-11-21)

Two interleaved rounds of `make bench-e2e` on the dev laptop (load average
around 8), release binary (thin LTO), 1 M records.

| Target | Result |
|---|---|
| Pass-through (`generate_records` → `dummy`) ≥ 5 M rec/s | 70–117 M rec/s |
| CSV → filter → CSV ≥ 80% of the hand-written `csv` crate program | 90.1% / 94.4% |

The hand-written program (`crates/smeltd-engine/examples/csv_baseline.rs`,
`csv` 1.4) does the pipeline's work: reads `name,price,id,qty`, parses the
numbers, keeps `qty > 4` and writes the parsed values back (`ryu` floats,
`itoa` integers). `run.sh` checks its output is byte for byte the
pipeline's, so neither side skips work.

| Bench | Median | Peak RSS |
|---|---|---|
| `csv_filter_csv` (pipeline) | 457–469 ms | 20 MB |
| `csv_baseline_typed` (same work) | 412–443 ms | 3.4 MB |
| `csv_baseline_copy` (writes the original bytes, no re-formatting) | 270–293 ms | 3.4 MB |

The copy variant is the floor for any CSV filter and is shown for
reference only: the pipeline holds typed values, so it formats them again
on write. Parsing is not the gap: the Arrow CSV decoder with types reads
the file as fast as the `csv` crate (about 210 ms against 200–234 ms).

## CSV → filter → PostgreSQL (2026-11-21)

`make bench-pg` on the dev laptop (load average around 5), release binary
(thin LTO), PostgreSQL 17 in a local Podman container (durability off:
`fsync`, `synchronous_commit`, `full_page_writes`), 3 runs each. Input:
10 M records (238 MB) from `make_csv.pipeline.yaml`; the filter keeps
4,444,444 of them.

| Bench | Median | Peak RSS | Throughput |
|---|---|---|---|
| `csv_filter_pg`: read, type, filter, `COPY` into `orders` | 5.96 s (5.83–6.22) | 35 MB | 1.68 M rec/s read, 0.75 M rec/s written |
| `psql_copy`: psql `\copy` of the kept records from a ready CSV file | 6.99 s (6.44–18.4) | 10 MB | 0.64 M rec/s loaded |

The pipeline loads the table as fast as psql loads an already-filtered
file: writing goes through the binary `COPY` protocol, while reading,
typing and filtering run in parallel with it. The server is the limit.
The script checks the table afterwards (record count, no dropped or
changed value), so a fast but lossy run fails instead of counting.
