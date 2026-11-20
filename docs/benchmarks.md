# Benchmarks

Numbers come from the `release` profile (`lto = "fat"`, `codegen-units = 1`, `panic = "abort"`).
Budgets are in `backend/AGENTS.md` → Performance.

## How to measure

| Command | What | Tool |
|---|---|---|
| `make bench` | Per-node throughput (`nodes`), executor (`engine`), database nodes (`database`, `dialects`, need a container engine) | criterion, `bench` profile |
| `make bench-save` / `make bench-compare` | Save a baseline on one commit, fail when another is > 5% slower | criterion |
| `make bench-e2e` | Release binary on real pipelines in `backend/benches/e2e/`: startup, validate, pass-through, CSV → filter → CSV | hyperfine (wall clock, peak RSS) |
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
